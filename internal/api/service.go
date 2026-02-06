package api

import (
	"encoding/json"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"

	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/balancer"
	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/cluster"
	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/models"
)

type Server struct {
	nodeID   string
	balancer *balancer.Balancer
	cluster  *cluster.ClusterService
}

func NewServer(nodeID string, b *balancer.Balancer, c *cluster.ClusterService) *Server {
	return &Server{
		nodeID:   nodeID,
		balancer: b,
		cluster:  c,
	}
}

func (s *Server) Start(address string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleRedirect)
	mux.HandleFunc("/internal/replicate", s.handleReplicate)
	mux.HandleFunc("/internal/health-update", s.handleHealthUpdate)
	mux.HandleFunc("/internal/config-update", s.handleConfigUpdate)
	mux.HandleFunc("/lb-status", s.handleStatus)

	// Admin APIs
	mux.HandleFunc("/admin/nodes", s.handleAdminNodes)
	mux.HandleFunc("/admin/resources", s.handleAdminResources)
	mux.HandleFunc("/admin/rules", s.handleAdminRules)
	mux.HandleFunc("/admin/logs", s.handleLogs)
	mux.HandleFunc("/admin/flush-logs", s.handleFlushLogs)

	// Sync APIs for DKV notification
	mux.HandleFunc("/admin/sync-resource", s.handleSyncResource)
	mux.HandleFunc("/admin/sync-rule", s.handleSyncRule)

	return http.ListenAndServe(address, mux)
}

func (s *Server) handleRedirect(w http.ResponseWriter, r *http.Request) {
	resource, entry, ok := s.balancer.GetNextResource(r.Method, r.URL.Path)
	if !ok {
		log.Printf("[Load Balancer] %s: No healthy resources available for path %s", s.nodeID, r.URL.Path)
		http.Error(w, "No healthy resources available", http.StatusServiceUnavailable)
		return
	}

	log.Printf("[Load Balancer] %s: Proxying %s to %s (%s)", s.nodeID, r.URL.Path, resource.ID, resource.Address)

	// Replicate log to peers asynchronously
	go s.cluster.ReplicateLog(*entry)

	// Proxy to the selected resource
	target, err := url.Parse(resource.Address)
	if err != nil {
		http.Error(w, "Invalid resource address", http.StatusInternalServerError)
		return
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ServeHTTP(w, r)
}

func (s *Server) handleReplicate(w http.ResponseWriter, r *http.Request) {
	var logs []models.LogEntry
	if err := json.NewDecoder(r.Body).Decode(&logs); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if len(logs) > 0 {
		log.Printf("[Load Balancer] %s: Received %d log entries for replication", s.nodeID, len(logs))
	}
	s.balancer.MergeLogs(logs)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleHealthUpdate(w http.ResponseWriter, r *http.Request) {
	var update struct {
		ResourceID string `json:"resource_id"`
		Healthy    bool   `json:"healthy"`
	}
	if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	log.Printf("[Load Balancer] %s: Received health update for %s: healthy=%t", s.nodeID, update.ResourceID, update.Healthy)
	s.balancer.UpdateResourceStatus(update.ResourceID, update.Healthy)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	status := map[string]interface{}{
		"resources": s.balancer.GetResources(),
		"peers":     s.balancer.GetPeers(),
		"rules":     s.balancer.GetRules(),
		// Logs removed to keep status response light
	}
	json.NewEncoder(w).Encode(status)
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(s.balancer.GetLogs())
}

func (s *Server) handleFlushLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	truncate := r.URL.Query().Get("truncate") == "true"
	s.balancer.FlushLogs(truncate)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleConfigUpdate(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Operation string          `json:"operation"`
		Data      json.RawMessage `json:"data"`
		Rollback  bool            `json:"rollback"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if payload.Rollback {
		// If it's a rollback, we need to invert the operation
		switch payload.Operation {
		case "add_node":
			payload.Operation = "remove_node"
		case "remove_node":
			payload.Operation = "add_node"
		case "add_resource":
			payload.Operation = "remove_resource"
		case "remove_resource":
			payload.Operation = "add_resource"
		case "upsert_rule":
			payload.Operation = "remove_rule"
		case "remove_rule":
			payload.Operation = "upsert_rule"
		}
	}

	switch payload.Operation {
	case "add_node", "remove_node":
		var node models.Node
		json.Unmarshal(payload.Data, &node)
		s.balancer.UpdateNode(node, payload.Operation == "remove_node")
	case "add_resource", "remove_resource":
		var res models.Resource
		json.Unmarshal(payload.Data, &res)
		s.balancer.UpdateResource(res, payload.Operation == "remove_resource")
	case "upsert_rule", "remove_rule":
		var rule models.RedirectRule
		json.Unmarshal(payload.Data, &rule)
		s.balancer.UpdateRule(rule, payload.Operation == "remove_rule")
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleAdminNodes(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		var node models.Node
		json.NewDecoder(r.Body).Decode(&node)
		s.balancer.UpdateNode(node, false)
		s.cluster.BroadcastConfig("add_node", node)
		// Catch-up: pull logs from the new node (if it's not us) or have the new node pull from us
		// For simplicity, we assume the node calling the API is the one doing the management
	case http.MethodDelete:
		var node models.Node
		json.NewDecoder(r.Body).Decode(&node)
		s.balancer.UpdateNode(node, true)
		s.cluster.BroadcastConfig("remove_node", node)
	}
	json.NewEncoder(w).Encode(s.balancer.GetPeers())
}

func (s *Server) handleAdminResources(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		var res models.Resource
		json.NewDecoder(r.Body).Decode(&res)
		s.balancer.UpdateResource(res, false)
		s.cluster.BroadcastConfig("add_resource", res)
	case http.MethodDelete:
		var res models.Resource
		json.NewDecoder(r.Body).Decode(&res)
		s.balancer.UpdateResource(res, true)
		s.cluster.BroadcastConfig("remove_resource", res)
	}
	json.NewEncoder(w).Encode(s.balancer.GetResources())
}

func (s *Server) handleAdminRules(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost, http.MethodPut:
		var rule models.RedirectRule
		json.NewDecoder(r.Body).Decode(&rule)
		s.balancer.UpdateRule(rule, false)
		s.cluster.BroadcastConfig("upsert_rule", rule)
	case http.MethodDelete:
		var rule models.RedirectRule
		json.NewDecoder(r.Body).Decode(&rule)
		s.balancer.UpdateRule(rule, true)
		s.cluster.BroadcastConfig("remove_rule", rule)
	}
	json.NewEncoder(w).Encode(s.balancer.GetRules())
}

func (s *Server) handleSyncResource(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var res models.Resource
	if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	snapshot := s.balancer.GetSnapshot()
	s.balancer.UpdateResource(res, false)

	log.Printf("[Load Balancer] %s: Received synchronous resource sync for %s, replicating...", s.nodeID, res.ID)
	if err := s.cluster.SyncBroadcastConfig("add_resource", res); err != nil {
		log.Printf("[Load Balancer] %s: Synchronous replication failed: %v. Rolling back.", s.nodeID, err)
		s.balancer.ApplySnapshot(snapshot)
		s.cluster.BroadcastRollback("add_resource", res)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleSyncRule(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var rule models.RedirectRule
	if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	snapshot := s.balancer.GetSnapshot()
	s.balancer.UpdateRule(rule, false)

	log.Printf("[Load Balancer] %s: Received synchronous rule sync for %s, replicating...", s.nodeID, rule.ID)
	if err := s.cluster.SyncBroadcastConfig("upsert_rule", rule); err != nil {
		log.Printf("[Load Balancer] %s: Synchronous replication failed: %v. Rolling back.", s.nodeID, err)
		s.balancer.ApplySnapshot(snapshot)
		s.cluster.BroadcastRollback("upsert_rule", rule)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}
