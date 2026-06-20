package loadbalancer

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"gateway/internal/models"
)

// leastConn routes each request to the upstream with the fewest active connections.
// Next increments the in-flight counter; Report decrements it when the request finishes.
type leastConn struct {
	mu       sync.Mutex
	inflight map[string]*int64 // upstream ID → in-flight request count
}

func newLeastConn() *leastConn {
	return &leastConn{inflight: make(map[string]*int64)}
}

func (l *leastConn) Next(upstreams []*models.Upstream, _ ...string) *models.Upstream {
	if len(upstreams) == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	for _, u := range upstreams {
		if _, ok := l.inflight[u.ID]; !ok {
			var n int64
			l.inflight[u.ID] = &n
		}
	}

	var best *models.Upstream
	minCount := int64(math.MaxInt64)
	for _, u := range upstreams {
		if n := atomic.LoadInt64(l.inflight[u.ID]); n < minCount {
			minCount = n
			best = u
		}
	}

	if best != nil {
		atomic.AddInt64(l.inflight[best.ID], 1)
	}
	return best
}

func (l *leastConn) Report(upstream *models.Upstream, _ time.Duration, _ bool) {
	if upstream == nil {
		return
	}
	l.mu.Lock()
	if p, ok := l.inflight[upstream.ID]; ok {
		atomic.AddInt64(p, -1)
	}
	l.mu.Unlock()
}
