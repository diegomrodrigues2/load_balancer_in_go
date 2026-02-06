package cluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"

	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/models"
)

type ClusterService struct {
	nodeID string
	peers  []models.Node
}

func NewClusterService(nodeID string, peers []models.Node) *ClusterService {
	return &ClusterService{
		nodeID: nodeID,
		peers:  peers,
	}
}

func (c *ClusterService) BroadcastConfig(operation string, data interface{}) {
	payload, _ := json.Marshal(map[string]interface{}{
		"operation": operation,
		"data":      data,
	})
	for _, peer := range c.peers {
		if peer.ID == c.nodeID {
			continue
		}
		go func(p models.Node) {
			url := fmt.Sprintf("http://%s/internal/config-update", p.Address)
			resp, err := http.Post(url, "application/json", bytes.NewBuffer(payload))
			if err == nil {
				resp.Body.Close()
			}
		}(peer)
	}
}

func (c *ClusterService) SyncBroadcastConfig(operation string, data interface{}) error {
	payload, _ := json.Marshal(map[string]interface{}{
		"operation": operation,
		"data":      data,
	})

	var wg sync.WaitGroup
	errChan := make(chan error, len(c.peers))

	for _, peer := range c.peers {
		if peer.ID == c.nodeID {
			continue
		}

		wg.Add(1)
		go func(p models.Node) {
			defer wg.Done()
			url := fmt.Sprintf("http://%s/internal/config-update", p.Address)
			resp, err := http.Post(url, "application/json", bytes.NewBuffer(payload))
			if err != nil {
				errChan <- fmt.Errorf("peer %s unreachable: %v", p.ID, err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errChan <- fmt.Errorf("peer %s returned error: %d", p.ID, resp.StatusCode)
			}
		}(peer)
	}

	wg.Wait()
	close(errChan)

	if len(errChan) > 0 {
		var combinedErr string
		for err := range errChan {
			combinedErr += err.Error() + "; "
		}
		return fmt.Errorf("sync broadcast failed: %s", combinedErr)
	}

	return nil
}

func (c *ClusterService) BroadcastRollback(operation string, data interface{}) {
	payload, _ := json.Marshal(map[string]interface{}{
		"operation": operation,
		"data":      data,
		"rollback":  true,
	})
	log.Printf("[Load Balancer] %s: Broadcasting ROLLBACK for %s to peers", c.nodeID, operation)
	for _, peer := range c.peers {
		if peer.ID == c.nodeID {
			continue
		}
		go func(p models.Node) {
			url := fmt.Sprintf("http://%s/internal/config-update", p.Address)
			resp, err := http.Post(url, "application/json", bytes.NewBuffer(payload))
			if err == nil {
				resp.Body.Close()
			}
		}(peer)
	}
}

func (c *ClusterService) ReplicateLog(entry models.LogEntry) {
	for _, peer := range c.peers {
		if peer.ID == c.nodeID {
			continue
		}
		go c.sendLogs(peer, []models.LogEntry{entry})
	}
}

func (c *ClusterService) sendLogs(peer models.Node, logs []models.LogEntry) {
	data, _ := json.Marshal(logs)
	url := fmt.Sprintf("http://%s/internal/replicate", peer.Address)
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(data))
	if err != nil {
		log.Printf("[Load Balancer] %s: Error replicating logs to %s: %v", c.nodeID, peer.ID, err)
		return
	}
	log.Printf("[Load Balancer] %s: Successfully replicated %d log(s) to %s", c.nodeID, len(logs), peer.ID)
	resp.Body.Close()
}

func (c *ClusterService) BroadcastHealth(resourceID string, healthy bool) {
	data, _ := json.Marshal(map[string]interface{}{
		"resource_id": resourceID,
		"healthy":     healthy,
	})
	log.Printf("[Load Balancer] %s: Broadcasting health for %s (healthy=%t) to peers", c.nodeID, resourceID, healthy)
	for _, peer := range c.peers {
		if peer.ID == c.nodeID {
			continue
		}
		go func(p models.Node) {
			url := fmt.Sprintf("http://%s/internal/health-update", p.Address)
			resp, err := http.Post(url, "application/json", bytes.NewBuffer(data))
			if err == nil {
				resp.Body.Close()
			}
		}(peer)
	}
}

func (c *ClusterService) UpdatePeers(peers []models.Node) {
	c.peers = peers
}

func (c *ClusterService) SyncLogsWithPeer(peer models.Node) ([]models.LogEntry, error) {
	url := fmt.Sprintf("http://%s/admin/logs", peer.Address)
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer %s returned status %d", peer.ID, resp.StatusCode)
	}

	var logs []models.LogEntry
	if err := json.NewDecoder(resp.Body).Decode(&logs); err != nil {
		return nil, err
	}
	return logs, nil
}

func (c *ClusterService) SyncStateWithPeer(peer models.Node) (*models.Config, error) {
	url := fmt.Sprintf("http://%s/lb-status", peer.Address)
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer %s returned status %d", peer.ID, resp.StatusCode)
	}

	var status struct {
		Resources []models.Resource     `json:"resources"`
		Peers     []models.Node         `json:"peers"`
		Rules     []models.RedirectRule `json:"rules"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		return nil, err
	}

	return &models.Config{
		Resources:     status.Resources,
		Nodes:         status.Peers,
		RedirectRules: status.Rules,
	}, nil
}
