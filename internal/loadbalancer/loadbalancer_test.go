package loadbalancer

import (
	"fmt"
	"sync"
	"testing"

	"gateway/internal/models"
)

func makeUpstreams(ids ...string) []*models.Upstream {
	ups := make([]*models.Upstream, len(ids))
	for i, id := range ids {
		ups[i] = &models.Upstream{ID: id, Weight: 1}
	}
	return ups
}

// ── Round-Robin ───────────────────────────────────────────────────────────────

func TestRoundRobin_Order(t *testing.T) {
	lb := &roundRobin{}
	ups := makeUpstreams("a", "b", "c")

	want := []string{"a", "b", "c", "a", "b", "c"}
	for i, w := range want {
		got := lb.Next(ups)
		if got == nil {
			t.Fatalf("call %d: Next() returned nil", i+1)
		}
		if got.ID != w {
			t.Errorf("call %d: got %q; want %q", i+1, got.ID, w)
		}
	}
}

func TestRoundRobin_EvenDistribution(t *testing.T) {
	lb := &roundRobin{}
	ups := makeUpstreams("a", "b", "c")

	counts := make(map[string]int)
	for i := 0; i < 30; i++ {
		u := lb.Next(ups)
		if u == nil {
			t.Fatal("Next() returned nil")
		}
		counts[u.ID]++
	}

	for _, id := range []string{"a", "b", "c"} {
		if counts[id] != 10 {
			t.Errorf("upstream %q selected %d times; want 10", id, counts[id])
		}
	}
}

func TestRoundRobin_Empty(t *testing.T) {
	lb := &roundRobin{}
	if u := lb.Next(nil); u != nil {
		t.Errorf("Next(nil) = %v; want nil", u)
	}
	if u := lb.Next([]*models.Upstream{}); u != nil {
		t.Errorf("Next(empty) = %v; want nil", u)
	}
}

func TestRoundRobin_Concurrent(t *testing.T) {
	lb := &roundRobin{}
	ups := makeUpstreams("a", "b", "c")

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u := lb.Next(ups)
			if u == nil {
				t.Error("Next() returned nil under concurrency")
			}
		}()
	}
	wg.Wait()
}

// ── Weighted Round-Robin ──────────────────────────────────────────────────────

func TestWeightedRR_FavorsHigherWeight(t *testing.T) {
	lb := &weightedRR{state: make(map[string]int64)}
	ups := []*models.Upstream{
		{ID: "heavy", Weight: 4},
		{ID: "light", Weight: 1},
	}

	counts := make(map[string]int)
	for i := 0; i < 50; i++ {
		u := lb.Next(ups)
		if u == nil {
			t.Fatal("Next() returned nil")
		}
		counts[u.ID]++
	}

	// heavy should be selected ~4x more than light
	if counts["heavy"] <= counts["light"] {
		t.Errorf("heavy=%d, light=%d; heavy should dominate", counts["heavy"], counts["light"])
	}
}

func TestWeightedRR_Single(t *testing.T) {
	lb := &weightedRR{state: make(map[string]int64)}
	ups := []*models.Upstream{{ID: "only", Weight: 5}}

	for i := 0; i < 5; i++ {
		u := lb.Next(ups)
		if u == nil || u.ID != "only" {
			t.Errorf("Next() = %v; want 'only'", u)
		}
	}
}

func TestWeightedRR_Empty(t *testing.T) {
	lb := &weightedRR{state: make(map[string]int64)}
	if u := lb.Next(nil); u != nil {
		t.Errorf("Next(nil) = %v; want nil", u)
	}
}

func TestWeightedRR_ZeroWeights(t *testing.T) {
	lb := &weightedRR{state: make(map[string]int64)}
	ups := []*models.Upstream{{ID: "a", Weight: 0}, {ID: "b", Weight: 0}}
	// Should not panic and should return something
	u := lb.Next(ups)
	if u == nil {
		t.Error("Next() returned nil for zero-weight upstreams")
	}
}

// ── Least Connections ─────────────────────────────────────────────────────────

func TestLeastConn_PicksLeastBusy(t *testing.T) {
	lb := newLeastConn()
	a := &models.Upstream{ID: "a"}
	b := &models.Upstream{ID: "b"}
	ups := []*models.Upstream{a, b}

	first := lb.Next(ups) // a=0, b=0 → picks a (increments a to 1)
	if first == nil {
		t.Fatal("first Next() returned nil")
	}

	second := lb.Next(ups) // a=1, b=0 → picks b
	if second == nil {
		t.Fatal("second Next() returned nil")
	}

	if second.ID == first.ID {
		t.Errorf("second pick should route to different upstream (least-busy); both got %q", first.ID)
	}
}

func TestLeastConn_ReportDecrement(t *testing.T) {
	lb := newLeastConn()
	a := &models.Upstream{ID: "a"}
	b := &models.Upstream{ID: "b"}
	ups := []*models.Upstream{a, b}

	first := lb.Next(ups)  // a → a.inflight=1
	second := lb.Next(ups) // b → b.inflight=1
	_ = second

	lb.Report(first, 0, true) // a.inflight → 0

	third := lb.Next(ups) // a=0, b=1 → picks a again
	if third == nil {
		t.Fatal("third Next() returned nil")
	}
	if third.ID != first.ID {
		t.Errorf("after Report, expected %q (0 in-flight); got %q", first.ID, third.ID)
	}
}

func TestLeastConn_Empty(t *testing.T) {
	lb := newLeastConn()
	if u := lb.Next(nil); u != nil {
		t.Errorf("Next(nil) = %v; want nil", u)
	}
}

func TestLeastConn_ReportNilUpstream(t *testing.T) {
	lb := newLeastConn()
	// Should not panic
	lb.Report(nil, 0, true)
}

func TestLeastConn_Concurrent(t *testing.T) {
	lb := newLeastConn()
	ups := makeUpstreams("a", "b", "c")

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u := lb.Next(ups)
			if u != nil {
				lb.Report(u, 0, true)
			}
		}()
	}
	wg.Wait()
}

// ── IP Hash ───────────────────────────────────────────────────────────────────

func TestIPHash_Deterministic(t *testing.T) {
	lb := &ipHash{}
	ups := makeUpstreams("a", "b", "c")

	ip := "192.168.1.42"
	first := lb.Next(ups, ip)
	if first == nil {
		t.Fatal("Next() returned nil")
	}

	for i := 0; i < 20; i++ {
		got := lb.Next(ups, ip)
		if got == nil || got.ID != first.ID {
			t.Errorf("call %d: ipHash not deterministic for %q: got %v; want %q", i+2, ip, got, first.ID)
		}
	}
}

func TestIPHash_DifferentIPsDistribute(t *testing.T) {
	lb := &ipHash{}
	ups := makeUpstreams("a", "b", "c", "d")

	selected := make(map[string]bool)
	for i := 0; i < 100; i++ {
		ip := fmt.Sprintf("10.0.0.%d", i)
		u := lb.Next(ups, ip)
		if u == nil {
			t.Fatal("Next() returned nil")
		}
		selected[u.ID] = true
	}

	if len(selected) < 2 {
		t.Errorf("only %d unique upstreams selected from 100 distinct IPs; expected wider distribution", len(selected))
	}
}

func TestIPHash_NoHint(t *testing.T) {
	lb := &ipHash{}
	ups := makeUpstreams("a", "b")

	u := lb.Next(ups) // empty hint — should not panic
	if u == nil {
		t.Error("Next() returned nil with no hint")
	}
}

func TestIPHash_Empty(t *testing.T) {
	lb := &ipHash{}
	if u := lb.Next(nil); u != nil {
		t.Errorf("Next(nil) = %v; want nil", u)
	}
}

// ── Random ────────────────────────────────────────────────────────────────────

func TestRandom_ReturnsValidUpstream(t *testing.T) {
	lb := &random{}
	ups := makeUpstreams("a", "b", "c")

	idSet := make(map[string]bool)
	for _, u := range ups {
		idSet[u.ID] = true
	}

	for i := 0; i < 50; i++ {
		u := lb.Next(ups)
		if u == nil {
			t.Fatal("Next() returned nil")
		}
		if !idSet[u.ID] {
			t.Errorf("Next() returned unknown upstream %q", u.ID)
		}
	}
}

func TestRandom_Empty(t *testing.T) {
	lb := &random{}
	if u := lb.Next(nil); u != nil {
		t.Errorf("Next(nil) = %v; want nil", u)
	}
}

// ── Manager ───────────────────────────────────────────────────────────────────

func TestManager_Get_CachesInstance(t *testing.T) {
	m := NewManager()
	lb1 := m.Get("route1", RoundRobin)
	lb2 := m.Get("route1", RoundRobin)

	if lb1 != lb2 {
		t.Error("Manager.Get should return the same LoadBalancer instance for same route+strategy")
	}
}

func TestManager_Get_DifferentStrategies(t *testing.T) {
	m := NewManager()
	lb1 := m.Get("route1", RoundRobin)
	lb2 := m.Get("route1", IPHash)

	if lb1 == lb2 {
		t.Error("Manager.Get should return different LoadBalancers for different strategies on same route")
	}
}

func TestManager_Get_DifferentRoutes(t *testing.T) {
	m := NewManager()
	lb1 := m.Get("route1", RoundRobin)
	lb2 := m.Get("route2", RoundRobin)

	if lb1 == lb2 {
		t.Error("Manager.Get should return different LoadBalancers for different routes")
	}
}

func TestManager_Get_Concurrent(t *testing.T) {
	m := NewManager()
	var wg sync.WaitGroup

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lb := m.Get("shared-route", RoundRobin)
			if lb == nil {
				t.Error("Manager.Get returned nil")
			}
		}()
	}
	wg.Wait()
}

// ── New factory ───────────────────────────────────────────────────────────────

func TestNew_AllStrategies(t *testing.T) {
	strategies := []Strategy{RoundRobin, WeightedRoundRobin, LeastConnections, IPHash, Random}
	ups := makeUpstreams("a", "b")

	for _, s := range strategies {
		lb := New(s)
		if lb == nil {
			t.Errorf("New(%q) returned nil", s)
			continue
		}
		u := lb.Next(ups)
		if u == nil {
			t.Errorf("New(%q).Next() returned nil", s)
		}
		lb.Report(u, 0, true)
	}
}

func TestNew_UnknownStrategyDefaultsToRoundRobin(t *testing.T) {
	lb := New("unknown_strategy")
	if lb == nil {
		t.Fatal("New(unknown) returned nil")
	}
	ups := makeUpstreams("a", "b", "c")
	// Round-robin visits in order; verify first call returns "a"
	if u := lb.Next(ups); u == nil || u.ID != "a" {
		t.Errorf("New(unknown).Next() = %v; want upstream a (round-robin default)", u)
	}
}
