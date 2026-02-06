package balancer

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"path"
	"sync"
	"time"

	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/models"
)

type Balancer struct {
	mu          sync.RWMutex
	resources   map[string]*models.Resource
	rules       []models.RedirectRule
	responsible map[string]bool // IDs of resources this node is responsible for
	logs        []models.LogEntry
	nodeID      string
	logFilePath string
	peers       map[string]models.Node
	maxLogs     int
}

func NewBalancer(nodeID string, nodes []models.Node, initialResources []models.Resource, rules []models.RedirectRule, logFilePath string, maxLogs int) *Balancer {
	if maxLogs <= 0 {
		maxLogs = 1000 // default
	}
	resMap := make(map[string]*models.Resource)
	for _, r := range initialResources {
		res := r
		resMap[res.ID] = &res
	}
	peerMap := make(map[string]models.Node)
	for _, n := range nodes {
		peerMap[n.ID] = n
	}
	b := &Balancer{
		resources:   resMap,
		rules:       rules,
		responsible: make(map[string]bool),
		nodeID:      nodeID,
		logFilePath: logFilePath,
		peers:       peerMap,
		maxLogs:     maxLogs,
	}
	b.recoverLogs()
	return b
}

func (b *Balancer) SetResponsible(resourceIDs []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.responsible = make(map[string]bool)
	for _, id := range resourceIDs {
		b.responsible[id] = true
	}
}

func (b *Balancer) GetNextResource(method string, path string) (*models.Resource, *models.LogEntry, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// 1. Find the applicable rule based on method and path
	targetResourceIDs := b.matchRule(method, path)

	// 2. Select the best resource from the target group (or all resources if no rule matches)
	var selected *models.Resource
	minCount := int64(math.MaxInt64)

	// Helper to find best resource in a list of IDs
	findBest := func(ids []string) *models.Resource {
		var best *models.Resource
		localMin := int64(math.MaxInt64)
		for _, id := range ids {
			r, ok := b.resources[id]
			if !ok || !r.Healthy {
				continue
			}

			effectiveCount := r.RequestCount
			if !b.responsible[id] {
				effectiveCount += 1000000
			}

			if effectiveCount < localMin {
				localMin = effectiveCount
				best = r
			}
		}
		return best
	}

	if len(targetResourceIDs) > 0 {
		selected = findBest(targetResourceIDs)
	}

	// Falls back to ANY healthy resource if no rule matched or no target resource in rule is healthy
	if selected == nil {
		for _, r := range b.resources {
			if r.Healthy && r.RequestCount < minCount {
				minCount = r.RequestCount
				selected = r
			}
		}
	}

	if selected != nil {
		selected.RequestCount++
		entry := models.LogEntry{
			ID:                   fmt.Sprintf("%d-%s", time.Now().UnixNano(), b.nodeID),
			NodeID:               b.nodeID,
			ResourceID:           selected.ID,
			Timestamp:            time.Now(),
			Metadata:             method + " " + path,
			ResourceRequestCount: selected.RequestCount,
		}
		b.logs = append(b.logs, entry)

		// Prune logs if they exceed maxLogs
		if len(b.logs) > b.maxLogs {
			b.logs = b.logs[len(b.logs)-b.maxLogs:]
		}

		b.persistLog(entry)
		return selected, &entry, true
	}

	return nil, nil, false
}

func (b *Balancer) matchRule(method string, pathName string) []string {
	for _, rule := range b.rules {
		// Check method
		methodMatched := len(rule.Methods) == 0
		for _, m := range rule.Methods {
			if m == method {
				methodMatched = true
				break
			}
		}

		if methodMatched && b.globMatch(rule.Pattern, pathName) {
			return rule.ResourceIDs
		}
	}
	return nil
}

func (b *Balancer) globMatch(pattern, pathName string) bool {
	matched, err := path.Match(pattern, pathName)
	if err != nil {
		return false
	}
	return matched
}

func (b *Balancer) UpdateResourceStatus(resourceID string, healthy bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if r, ok := b.resources[resourceID]; ok {
		r.Healthy = healthy
		r.LastUpdate = time.Now()
	}
}

func (b *Balancer) persistLog(entry models.LogEntry) {
	if b.logFilePath == "" {
		return
	}
	f, err := os.OpenFile(b.logFilePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()

	data, _ := json.Marshal(entry)
	f.Write(append(data, '\n'))
}

func (b *Balancer) recoverLogs() {
	if b.logFilePath == "" {
		return
	}
	f, err := os.Open(b.logFilePath)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var entry models.LogEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err == nil {
			b.logs = append(b.logs, entry)
			if r, ok := b.resources[entry.ResourceID]; ok {
				r.RequestCount++
			}
		}
	}
}

func (b *Balancer) GetLogs() []models.LogEntry {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return append([]models.LogEntry{}, b.logs...)
}

func (b *Balancer) MergeLogs(newLogs []models.LogEntry) {
	b.mu.Lock()
	defer b.mu.Unlock()

	seen := make(map[string]bool)
	for _, l := range b.logs {
		seen[l.ID] = true
	}

	for _, l := range newLogs {
		if !seen[l.ID] {
			b.logs = append(b.logs, l)
			b.persistLog(l)
			// Also update local count for the resource
			if r, ok := b.resources[l.ResourceID]; ok {
				// Only update if the log entry represents a "newer" state or we are just summing
				// Since these are request counts, we should ensure we don't double count if we already counted it elsewhere
				// However, given the current simple logic, we increment.
				r.RequestCount++
			}
		}
	}

	// Prune logs if they exceed maxLogs
	if len(b.logs) > b.maxLogs {
		b.logs = b.logs[len(b.logs)-b.maxLogs:]
	}
}

func (b *Balancer) FlushLogs(truncateFile bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.logs = []models.LogEntry{}

	if truncateFile && b.logFilePath != "" {
		os.WriteFile(b.logFilePath, []byte{}, 0644)
	}
}

func (b *Balancer) GetResources() []models.Resource {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var res []models.Resource
	for _, r := range b.resources {
		res = append(res, *r)
	}
	return res
}

func (b *Balancer) GetPeers() []models.Node {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var peers []models.Node
	for _, p := range b.peers {
		peers = append(peers, p)
	}
	return peers
}

func (b *Balancer) GetRules() []models.RedirectRule {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return append([]models.RedirectRule{}, b.rules...)
}

func (b *Balancer) UpdateNode(node models.Node, remove bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if remove {
		delete(b.peers, node.ID)
	} else {
		b.peers[node.ID] = node
	}
}

func (b *Balancer) UpdateResource(res models.Resource, remove bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if remove {
		delete(b.resources, res.ID)
		delete(b.responsible, res.ID)
	} else {
		if _, ok := b.resources[res.ID]; !ok {
			r := res
			b.resources[res.ID] = &r
		}
	}
}

func (b *Balancer) UpdateRule(rule models.RedirectRule, remove bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if remove {
		for i, r := range b.rules {
			if r.ID == rule.ID {
				b.rules = append(b.rules[:i], b.rules[i+1:]...)
				break
			}
		}
	} else {
		found := false
		for i, r := range b.rules {
			if r.ID == rule.ID {
				b.rules[i] = rule
				found = true
				break
			}
		}
		if !found {
			b.rules = append(b.rules, rule)
		}
	}
}

// BalancerSnapshot holds the state of the balancer for rollback purposes
type BalancerSnapshot struct {
	Resources map[string]models.Resource
	Rules     []models.RedirectRule
}

func (b *Balancer) GetSnapshot() *BalancerSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()

	snapshot := &BalancerSnapshot{
		Resources: make(map[string]models.Resource),
		Rules:     make([]models.RedirectRule, len(b.rules)),
	}

	for id, res := range b.resources {
		snapshot.Resources[id] = *res
	}
	copy(snapshot.Rules, b.rules)

	return snapshot
}

func (b *Balancer) ApplySnapshot(snapshot *BalancerSnapshot) {
	b.mu.Lock()
	defer b.mu.Unlock()

	resMap := make(map[string]*models.Resource)
	for id, r := range snapshot.Resources {
		res := r
		resMap[id] = &res
	}

	b.resources = resMap
	b.rules = snapshot.Rules
	log.Printf("[Load Balancer] %s: Reverted configuration to snapshot", b.nodeID)
}
