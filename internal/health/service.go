package health

import (
	"hash/fnv"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/diegomrodrigues2/my_own_aws/load_balancer/internal/models"
)

type StatusUpdateHandler interface {
	UpdateResourceStatus(resourceID string, healthy bool)
	SetResponsible(resourceIDs []string)
	GetPeers() []models.Node
	GetResources() []models.Resource
}

type HealthService struct {
	mu             sync.RWMutex
	nodeID         string
	peers          []models.Node
	resources      []models.Resource
	balancer       StatusUpdateHandler
	onStatusUpdate func(resourceID string, healthy bool)
}

func NewHealthService(nodeID string, peers []models.Node, resources []models.Resource, b StatusUpdateHandler, updateHandler func(string, bool)) *HealthService {
	return &HealthService{
		nodeID:         nodeID,
		peers:          peers,
		resources:      resources,
		balancer:       b,
		onStatusUpdate: updateHandler,
	}
}

func (h *HealthService) Start() {
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		for range ticker.C {
			h.refreshConfig()
			h.checkPartition()
		}
	}()
}

func (h *HealthService) refreshConfig() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.peers = h.balancer.GetPeers()
	h.resources = h.balancer.GetResources()
}

func (h *HealthService) checkPartition() {
	h.mu.RLock()
	myResources := h.getMyPartition()
	h.mu.RUnlock()

	var myResourceIDs []string
	for _, res := range myResources {
		myResourceIDs = append(myResourceIDs, res.ID)
		go h.performCheck(res)
	}
	h.balancer.SetResponsible(myResourceIDs)
}

func (h *HealthService) performCheck(res models.Resource) {
	resp, err := http.Get(res.Address + "/health")
	newHealthy := err == nil && resp.StatusCode == http.StatusOK
	if resp != nil {
		resp.Body.Close()
	}

	if res.Healthy != newHealthy {
		log.Printf("[Load Balancer] %s: Health status changed for %s: healthy=%t", h.nodeID, res.ID, newHealthy)
	}
	h.onStatusUpdate(res.ID, newHealthy)
}

func (h *HealthService) getMyPartition() []models.Resource {
	// Simple deterministic partitioning: sort resources and nodes, then use hash
	var myResources []models.Resource

	// Ensure peers and resources are sorted for deterministic behavior
	nodes := append([]models.Node{}, h.peers...)
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })

	resources := append([]models.Resource{}, h.resources...)
	sort.Slice(resources, func(i, j int) bool { return resources[i].ID < resources[j].ID })

	for _, res := range resources {
		if h.isResponsible(res.ID, nodes) {
			myResources = append(myResources, res)
		}
	}
	return myResources
}

func (h *HealthService) isResponsible(resourceID string, nodes []models.Node) bool {
	if len(nodes) == 0 {
		return false
	}
	hasher := fnv.New32a()
	hasher.Write([]byte(resourceID))
	index := hasher.Sum32() % uint32(len(nodes))
	return nodes[index].ID == h.nodeID
}

func (h *HealthService) UpdatePeers(peers []models.Node) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.peers = peers
}

func (h *HealthService) UpdateResources(res []models.Resource) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resources = res
}
