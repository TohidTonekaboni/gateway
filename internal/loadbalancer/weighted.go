package loadbalancer

import (
	"sync"
	"time"

	"gateway/internal/models"
)

// weightedRR is the smooth weighted round-robin algorithm (Nginx variant).
// Each round every upstream's current weight rises by its configured weight;
// the winner's current weight is then reduced by the total, keeping distribution smooth.
type weightedRR struct {
	mu    sync.Mutex
	state map[string]int64 // upstream ID → running current weight
}

func (w *weightedRR) Next(upstreams []*models.Upstream, _ ...string) *models.Upstream {
	if len(upstreams) == 0 {
		return nil
	}
	if len(upstreams) == 1 {
		return upstreams[0]
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	var total int64
	for _, u := range upstreams {
		w.state[u.ID] += int64(u.Weight)
		total += int64(u.Weight)
	}

	var best *models.Upstream
	var maxW int64
	for i, u := range upstreams {
		if i == 0 || w.state[u.ID] > maxW {
			maxW = w.state[u.ID]
			best = u
		}
	}

	if best != nil {
		w.state[best.ID] -= total
	}
	return best
}

func (w *weightedRR) Report(_ *models.Upstream, _ time.Duration, _ bool) {}
