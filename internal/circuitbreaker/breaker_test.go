package circuitbreaker_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker"

	"gateway/internal/circuitbreaker"
)

func newMgr(t *testing.T, threshold int, timeout time.Duration) (*circuitbreaker.Manager, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return circuitbreaker.NewManager(rdb, threshold, timeout, nil), mr
}

var errUpstream = errors.New("upstream failure")

// --- State machine ---

func TestInitiallyClosed(t *testing.T) {
	mgr, _ := newMgr(t, 5, 30*time.Second)
	if got := mgr.State("u1"); got != gobreaker.StateClosed {
		t.Fatalf("want StateClosed on init, got %v", got)
	}
	if mgr.IsOpen("u1") {
		t.Fatal("IsOpen must be false on init")
	}
}

func TestOpensAfterConsecutiveFailures(t *testing.T) {
	const threshold = 3
	mgr, _ := newMgr(t, threshold, 30*time.Second)

	for i := 0; i < threshold; i++ {
		_ = mgr.Execute("u1", func() error { return errUpstream })
	}
	if got := mgr.State("u1"); got != gobreaker.StateOpen {
		t.Fatalf("want StateOpen after %d failures, got %v", threshold, got)
	}
}

func TestSuccessResetConsecutiveCount(t *testing.T) {
	// 2 failures, then 1 success, then 2 more failures — should stay closed
	// because the consecutive counter resets on success.
	mgr, _ := newMgr(t, 3, 30*time.Second)

	_ = mgr.Execute("u1", func() error { return errUpstream })
	_ = mgr.Execute("u1", func() error { return errUpstream })
	_ = mgr.Execute("u1", func() error { return nil }) // success → reset
	_ = mgr.Execute("u1", func() error { return errUpstream })
	_ = mgr.Execute("u1", func() error { return errUpstream })

	if got := mgr.State("u1"); got != gobreaker.StateClosed {
		t.Fatalf("want StateClosed — consecutive count was reset by success, got %v", got)
	}
}

func TestFastFailWhenOpen(t *testing.T) {
	const threshold = 3
	mgr, _ := newMgr(t, threshold, 30*time.Second)

	for i := 0; i < threshold; i++ {
		_ = mgr.Execute("u1", func() error { return errUpstream })
	}

	called := false
	err := mgr.Execute("u1", func() error { called = true; return nil })

	if called {
		t.Fatal("upstream fn must not be called when circuit is open")
	}
	if !errors.Is(err, gobreaker.ErrOpenState) {
		t.Fatalf("want ErrOpenState, got %v", err)
	}
}

func TestTransitionsToHalfOpenAndCloses(t *testing.T) {
	const threshold = 2
	mgr, _ := newMgr(t, threshold, 50*time.Millisecond)

	for i := 0; i < threshold; i++ {
		_ = mgr.Execute("u1", func() error { return errUpstream })
	}
	if mgr.State("u1") != gobreaker.StateOpen {
		t.Fatal("want StateOpen")
	}

	// Wait for the open timeout to expire → breaker moves to half-open.
	time.Sleep(80 * time.Millisecond)

	// A single successful probe should close the circuit.
	if err := mgr.Execute("u1", func() error { return nil }); err != nil {
		t.Fatalf("probe call should succeed, got %v", err)
	}
	if got := mgr.State("u1"); got != gobreaker.StateClosed {
		t.Fatalf("want StateClosed after successful probe, got %v", got)
	}
}

func TestHalfOpenFailureReopens(t *testing.T) {
	const threshold = 2
	mgr, _ := newMgr(t, threshold, 50*time.Millisecond)

	for i := 0; i < threshold; i++ {
		_ = mgr.Execute("u1", func() error { return errUpstream })
	}
	time.Sleep(80 * time.Millisecond)

	// Probe fails → circuit should re-open.
	_ = mgr.Execute("u1", func() error { return errUpstream })

	if got := mgr.State("u1"); got != gobreaker.StateOpen {
		t.Fatalf("want StateOpen after failed probe, got %v", got)
	}
}

// --- Redis sync ---

func TestStateSyncedToRedis(t *testing.T) {
	const threshold = 2
	mgr, mr := newMgr(t, threshold, 30*time.Second)

	for i := 0; i < threshold; i++ {
		_ = mgr.Execute("u-sync", func() error { return errUpstream })
	}

	val, err := mr.Get("cb:u-sync")
	if err != nil {
		t.Fatalf("expected Redis key cb:u-sync, got error: %v", err)
	}
	if val != "open" {
		t.Fatalf("want 'open' in Redis, got %q", val)
	}
}

func TestClosedSyncedToRedisAfterProbe(t *testing.T) {
	const threshold = 2
	mgr, mr := newMgr(t, threshold, 50*time.Millisecond)

	for i := 0; i < threshold; i++ {
		_ = mgr.Execute("u-sync2", func() error { return errUpstream })
	}
	time.Sleep(80 * time.Millisecond)
	_ = mgr.Execute("u-sync2", func() error { return nil }) // close circuit

	val, err := mr.Get("cb:u-sync2")
	if err != nil {
		t.Fatalf("expected Redis key: %v", err)
	}
	if val != "closed" {
		t.Fatalf("want 'closed' in Redis after probe, got %q", val)
	}
}

// --- Startup restore ---

func TestRestoresOpenStateFromRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	// Pre-seed Redis as if a previous replica had opened this circuit.
	if err := mr.Set("cb:u-restore", "open"); err != nil {
		t.Fatal(err)
	}

	mgr := circuitbreaker.NewManager(rdb, 3, 30*time.Second)

	if got := mgr.State("u-restore"); got != gobreaker.StateOpen {
		t.Fatalf("want StateOpen after restore from Redis, got %v", got)
	}

	called := false
	err := mgr.Execute("u-restore", func() error { called = true; return nil })
	if called {
		t.Fatal("upstream must not be called after Redis restore to open")
	}
	if !errors.Is(err, gobreaker.ErrOpenState) {
		t.Fatalf("want ErrOpenState, got %v", err)
	}
}

func TestRestoresClosedStateFromRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	if err := mr.Set("cb:u-was-closed", "closed"); err != nil {
		t.Fatal(err)
	}

	mgr := circuitbreaker.NewManager(rdb, 3, 30*time.Second)

	if got := mgr.State("u-was-closed"); got != gobreaker.StateClosed {
		t.Fatalf("want StateClosed, got %v", got)
	}
}

func TestNoRedisKeyStartsClosed(t *testing.T) {
	mgr, _ := newMgr(t, 3, 30*time.Second)
	if got := mgr.State("u-fresh"); got != gobreaker.StateClosed {
		t.Fatalf("want StateClosed for unknown upstream, got %v", got)
	}
}

// --- Isolation ---

func TestMultipleUpstreamsAreIsolated(t *testing.T) {
	const threshold = 2
	mgr, _ := newMgr(t, threshold, 30*time.Second)

	for i := 0; i < threshold; i++ {
		_ = mgr.Execute("u1", func() error { return errUpstream })
	}

	if mgr.State("u2") != gobreaker.StateClosed {
		t.Fatal("u2 must remain closed when u1 is open")
	}

	called := false
	err := mgr.Execute("u2", func() error { called = true; return nil })
	if !called || err != nil {
		t.Fatalf("u2 must be callable while u1 is open: called=%v err=%v", called, err)
	}
}

func TestConcurrentAccessSafe(t *testing.T) {
	mgr, _ := newMgr(t, 100, 30*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan struct{})
	for i := 0; i < 50; i++ {
		go func(id string) {
			for {
				select {
				case <-ctx.Done():
					done <- struct{}{}
					return
				default:
					_ = mgr.Execute(id, func() error { return nil })
				}
			}
		}(fmt.Sprintf("upstream-%d", i%5))
	}
	for i := 0; i < 50; i++ {
		<-done
	}
}
