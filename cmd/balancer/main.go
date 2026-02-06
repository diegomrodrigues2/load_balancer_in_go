package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/api"
	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/balancer"
	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/cluster"
	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/health"
	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/models"
)

func main() {
	configPath := flag.String("config", "config.json", "path to config file")
	nodeID := flag.String("node", "", "current node ID")
	logFile := flag.String("log-file", "", "path to log persistence file (optional)")
	flag.Parse()

	if *nodeID == "" {
		log.Fatal("node flag is required")
	}

	if *logFile == "" {
		*logFile = *nodeID + ".log"
	}

	config, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	// Find current node address
	var address string
	for _, n := range config.Nodes {
		if n.ID == *nodeID {
			address = n.Address
			break
		}
	}
	if address == "" {
		log.Fatalf("node %s not found in config", *nodeID)
	}

	// Initialize Balancer
	b := balancer.NewBalancer(*nodeID, config.Nodes, config.Resources, config.RedirectRules, *logFile, config.MaxLogs)

	// Initialize Cluster Service
	c := cluster.NewClusterService(*nodeID, b.GetPeers())

	// Catch-up: if there are other peers, try to sync full state and logs from the first one
	for _, peer := range b.GetPeers() {
		if peer.ID != *nodeID {
			log.Printf("[Load Balancer] %s: Synchronizing state with peer %s...", *nodeID, peer.ID)

			// 1. Sync full state (Resources, Peers, Rules) to get latest RequestCounts
			peerConfig, err := c.SyncStateWithPeer(peer)
			if err == nil {
				// Update resources to get latest counts
				for _, r := range peerConfig.Resources {
					b.UpdateResource(r, false)
					// Manually update health status as it's not strictly part of "config" but part of live status
					b.UpdateResourceStatus(r.ID, r.Healthy)
				}

				// 2. Sync recently available logs
				logs, err := c.SyncLogsWithPeer(peer)
				if err == nil {
					b.MergeLogs(logs)
					log.Printf("[Load Balancer] %s: Synchronized %d log entries from %s", *nodeID, len(logs), peer.ID)
				}
				log.Printf("[Load Balancer] %s: Full state synchronization with %s complete", *nodeID, peer.ID)
				break
			}
			log.Printf("[Load Balancer] %s: Failed to sync with peer %s: %v", *nodeID, peer.ID, err)
		}
	}

	// Initialize Health Service
	h := health.NewHealthService(*nodeID, config.Nodes, config.Resources, b, func(resourceID string, healthy bool) {
		b.UpdateResourceStatus(resourceID, healthy)
		c.BroadcastHealth(resourceID, healthy)
	})

	// Start Health Checks
	h.Start()

	// 4. Start Background Log Flush (Automatic)
	if config.LogFlushInterval > 0 {
		log.Printf("[Load Balancer] %s: Automatic log flush enabled every %d seconds", *nodeID, config.LogFlushInterval)
		go func() {
			ticker := time.NewTicker(time.Duration(config.LogFlushInterval) * time.Second)
			for range ticker.C {
				b.FlushLogs(true)
				log.Printf("[Load Balancer] %s: Automatic log flush performed (memory cleared, file truncated)", *nodeID)
			}
		}()
	}

	// Initialize and Start API Server
	server := api.NewServer(*nodeID, b, c)
	log.Printf("Starting Load Balancer node %s on %s...", *nodeID, address)
	if err := server.Start(address); err != nil {
		log.Fatalf("failed to start server: %v", err)
	}
}

func loadConfig(path string) (*models.Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var config models.Config
	if err := json.NewDecoder(file).Decode(&config); err != nil {
		return nil, err
	}
	return &config, nil
}
