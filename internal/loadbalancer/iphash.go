package loadbalancer

import (
	"hash/fnv"
	"time"

	"gateway/internal/models"
)

// ipHash provides session affinity: the same client IP always maps to
// the same upstream (modulo upstream list changes).
type ipHash struct{}

func (h *ipHash) Next(upstreams []*models.Upstream, hint ...string) *models.Upstream {
	if len(upstreams) == 0 {
		return nil
	}
	ip := ""
	if len(hint) > 0 {
		ip = hint[0]
	}
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(ip))
	idx := int(hasher.Sum32() % uint32(len(upstreams)))
	return upstreams[idx]
}

func (h *ipHash) Report(_ *models.Upstream, _ time.Duration, _ bool) {}
