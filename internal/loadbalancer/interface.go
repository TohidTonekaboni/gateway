package loadbalancer

import (
	"sync"
	"time"

	"gateway/internal/models"
)

// LoadBalancer picks an upstream for each request and receives outcome reports
// so stateful strategies (LeastConn, Weighted) can maintain accurate counters.
type LoadBalancer interface {
	// Next selects an upstream. Pass the client IP as hint[0] for IPHash;
	// all other strategies ignore hint.
	Next(upstreams []*models.Upstream, hint ...string) *models.Upstream
	// Report is called after every Forward(), success or failure.
	Report(upstream *models.Upstream, latency time.Duration, success bool)
}

type Strategy string

const (
	RoundRobin         Strategy = "round_robin"
	WeightedRoundRobin Strategy = "weighted"
	LeastConnections   Strategy = "least_conn"
	IPHash             Strategy = "ip_hash"
	Random             Strategy = "random"
)

func New(s Strategy) LoadBalancer {
	switch s {
	case WeightedRoundRobin:
		return &weightedRR{state: make(map[string]int64)}
	case LeastConnections:
		return newLeastConn()
	case IPHash:
		return &ipHash{}
	case Random:
		return &random{}
	default:
		return &roundRobin{}
	}
}

// Manager creates and caches one LoadBalancer per route, keyed by routeID+strategy.
// Keying on both ensures a strategy change on a route gets a fresh LB with clean state.
type Manager struct {
	mu  sync.RWMutex
	lbs map[string]LoadBalancer
}

func NewManager() *Manager {
	return &Manager{lbs: make(map[string]LoadBalancer)}
}

func (m *Manager) Get(routeID string, s Strategy) LoadBalancer {
	key := routeID + ":" + string(s)

	m.mu.RLock()
	lb, ok := m.lbs[key]
	m.mu.RUnlock()
	if ok {
		return lb
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if lb, ok = m.lbs[key]; ok {
		return lb
	}
	lb = New(s)
	m.lbs[key] = lb
	return lb
}
