package circuitbreaker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker"

	"gateway/internal/metrics"
)

type Manager struct {
	rdb       *redis.Client
	threshold uint32
	timeout   time.Duration
	metrics   *metrics.Metrics
	mu        sync.RWMutex
	breakers  map[string]*gobreaker.CircuitBreaker
}

func NewManager(rdb *redis.Client, threshold int, timeout time.Duration, m *metrics.Metrics) *Manager {
	return &Manager{
		rdb:       rdb,
		threshold: uint32(threshold),
		timeout:   timeout,
		metrics:   m,
		breakers:  make(map[string]*gobreaker.CircuitBreaker),
	}
}

func (m *Manager) Execute(upstreamID string, fn func() error) error {
	cb := m.getOrCreate(upstreamID)
	_, err := cb.Execute(func() (any, error) {
		return nil, fn()
	})
	return err
}

func (m *Manager) State(upstreamID string) gobreaker.State {
	return m.getOrCreate(upstreamID).State()
}

func (m *Manager) IsOpen(upstreamID string) bool {
	return m.State(upstreamID) == gobreaker.StateOpen
}

func (m *Manager) getOrCreate(upstreamID string) *gobreaker.CircuitBreaker {
	m.mu.RLock()
	cb := m.breakers[upstreamID]
	m.mu.RUnlock()
	if cb != nil {
		return cb
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if cb = m.breakers[upstreamID]; cb != nil {
		return cb
	}

	cb = m.newBreaker(upstreamID)
	m.restoreFromRedis(context.Background(), upstreamID, cb)
	m.breakers[upstreamID] = cb
	return cb
}

func (m *Manager) newBreaker(upstreamID string) *gobreaker.CircuitBreaker {
	return gobreaker.NewCircuitBreaker(gobreaker.Settings{
		Name:        upstreamID,
		MaxRequests: 1,
		Interval:    0,
		Timeout:     m.timeout,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return counts.ConsecutiveFailures >= m.threshold
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			_ = m.rdb.Set(context.Background(), redisKey(name), stateStr(to), 0).Err()
			if m.metrics != nil {
				m.metrics.CBState.WithLabelValues(name).Set(cbStateNum(to))
			}
		},
	})
}

func (m *Manager) restoreFromRedis(ctx context.Context, upstreamID string, cb *gobreaker.CircuitBreaker) {
	val, err := m.rdb.Get(ctx, redisKey(upstreamID)).Result()
	if err != nil || val == "closed" {
		return
	}
	for i := uint32(0); i < m.threshold; i++ {
		_, _ = cb.Execute(func() (any, error) {
			return nil, fmt.Errorf("startup: restoring circuit state %q for %s", val, upstreamID)
		})
	}
}

func redisKey(upstreamID string) string { return "cb:" + upstreamID }

func stateStr(s gobreaker.State) string {
	switch s {
	case gobreaker.StateOpen:
		return "open"
	case gobreaker.StateHalfOpen:
		return "half_open"
	default:
		return "closed"
	}
}

func cbStateNum(s gobreaker.State) float64 {
	switch s {
	case gobreaker.StateOpen:
		return 1
	case gobreaker.StateHalfOpen:
		return 2
	default:
		return 0
	}
}
