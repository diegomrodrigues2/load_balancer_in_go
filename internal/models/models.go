package models

import "time"

type Resource struct {
	ID           string    `json:"id"`
	Address      string    `json:"address"`
	Healthy      bool      `json:"healthy"`
	RequestCount int64     `json:"request_count"`
	LastUpdate   time.Time `json:"last_update"`
}

type Node struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

type LogEntry struct {
	ID                   string    `json:"id"`
	NodeID               string    `json:"node_id"`
	ResourceID           string    `json:"resource_id"`
	Timestamp            time.Time `json:"timestamp"`
	Metadata             string    `json:"metadata"`
	ResourceRequestCount int64     `json:"resource_request_count"`
}

type RedirectRule struct {
	ID          string   `json:"id"`
	Methods     []string `json:"methods"`      // e.g. ["POST", "PUT"]
	Pattern     string   `json:"pattern"`      // e.g. "/api/v1/write/*"
	ResourceIDs []string `json:"resource_ids"` // IDs of resources associated with this rule
}

type Config struct {
	CurrentNodeID    string         `json:"current_node_id"`
	Nodes            []Node         `json:"nodes"`
	Resources        []Resource     `json:"resources"`
	RedirectRules    []RedirectRule `json:"redirect_rules"`
	MaxLogs          int            `json:"max_logs"`
	LogFlushInterval int            `json:"log_flush_interval"` // in seconds
}
