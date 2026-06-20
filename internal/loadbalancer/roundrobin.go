package loadbalancer

import (
	"sync/atomic"
	"time"

	"gateway/internal/models"
)

type roundRobin struct {
	counter uint64
}

func (r *roundRobin) Next(upstreams []*models.Upstream, _ ...string) *models.Upstream {
	if len(upstreams) == 0 {
		return nil
	}
	idx := atomic.AddUint64(&r.counter, 1) - 1
	return upstreams[idx%uint64(len(upstreams))]
}

func (r *roundRobin) Report(_ *models.Upstream, _ time.Duration, _ bool) {}
