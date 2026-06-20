package loadbalancer

import (
	"math/rand"
	"time"

	"gateway/internal/models"
)

type random struct{}

func (r *random) Next(upstreams []*models.Upstream, _ ...string) *models.Upstream {
	if len(upstreams) == 0 {
		return nil
	}
	return upstreams[rand.Intn(len(upstreams))]
}

func (r *random) Report(_ *models.Upstream, _ time.Duration, _ bool) {}
