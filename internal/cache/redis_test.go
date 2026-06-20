package cache_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"gateway/internal/cache"
)

func newTestCache(t *testing.T) (*cache.Cache, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return cache.NewFromClient(rdb), mr
}

func TestCache_GetMiss(t *testing.T) {
	c, _ := newTestCache(t)
	_, err := c.Get(context.Background(), "missing-key")
	if err != cache.ErrCacheMiss {
		t.Errorf("err = %v; want ErrCacheMiss", err)
	}
}

func TestCache_SetGet(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()

	if err := c.Set(ctx, "k", "hello", time.Minute); err != nil {
		t.Fatal(err)
	}
	got, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if got != "hello" {
		t.Errorf("Get() = %q; want hello", got)
	}
}

func TestCache_TTLExpires(t *testing.T) {
	c, mr := newTestCache(t)
	ctx := context.Background()

	if err := c.Set(ctx, "ttl-key", "val", 1*time.Second); err != nil {
		t.Fatal(err)
	}

	mr.FastForward(2 * time.Second)

	_, err := c.Get(ctx, "ttl-key")
	if err != cache.ErrCacheMiss {
		t.Errorf("expected ErrCacheMiss after TTL; got %v", err)
	}
}

func TestCache_Del(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()

	_ = c.Set(ctx, "del1", "v1", time.Minute)
	_ = c.Set(ctx, "del2", "v2", time.Minute)

	if err := c.Del(ctx, "del1", "del2"); err != nil {
		t.Fatal(err)
	}

	for _, k := range []string{"del1", "del2"} {
		if _, err := c.Get(ctx, k); err != cache.ErrCacheMiss {
			t.Errorf("key %q: expected ErrCacheMiss after Del; got %v", k, err)
		}
	}
}

func TestCache_Del_Empty(t *testing.T) {
	c, _ := newTestCache(t)
	if err := c.Del(context.Background()); err != nil {
		t.Errorf("Del(empty) = %v; want nil", err)
	}
}

func TestCache_Incr(t *testing.T) {
	c, mr := newTestCache(t)
	ctx := context.Background()

	n1, err := c.Incr(ctx, "counter", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if n1 != 1 {
		t.Errorf("first Incr = %d; want 1", n1)
	}

	n2, _ := c.Incr(ctx, "counter", 5*time.Second)
	if n2 != 2 {
		t.Errorf("second Incr = %d; want 2", n2)
	}

	// After TTL expires, counter resets.
	mr.FastForward(6 * time.Second)
	n3, _ := c.Incr(ctx, "counter", 5*time.Second)
	if n3 != 1 {
		t.Errorf("after TTL Incr = %d; want 1 (fresh start)", n3)
	}
}

func TestCache_SetGetJSON(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()

	type payload struct {
		Name string `json:"name"`
		Age  int    `json:"age"`
	}

	orig := payload{Name: "alice", Age: 30}
	if err := c.SetJSON(ctx, "json-key", orig, time.Minute); err != nil {
		t.Fatal(err)
	}

	var got payload
	hit, err := c.GetJSON(ctx, "json-key", &got)
	if err != nil {
		t.Fatal(err)
	}
	if !hit {
		t.Fatal("expected cache hit; got miss")
	}
	if got != orig {
		t.Errorf("GetJSON() = %+v; want %+v", got, orig)
	}
}

func TestCache_GetJSON_Miss(t *testing.T) {
	c, _ := newTestCache(t)
	var v any
	hit, err := c.GetJSON(context.Background(), "missing", &v)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if hit {
		t.Error("expected miss; got hit")
	}
}

func TestCache_DeleteByPattern(t *testing.T) {
	c, _ := newTestCache(t)
	ctx := context.Background()

	_ = c.Set(ctx, "route:GET:/api", "v1", time.Minute)
	_ = c.Set(ctx, "route:POST:/api", "v2", time.Minute)
	_ = c.Set(ctx, "other:key", "v3", time.Minute)

	if err := c.DeleteByPattern(ctx, "route:*"); err != nil {
		t.Fatal(err)
	}

	if _, err := c.Get(ctx, "route:GET:/api"); err != cache.ErrCacheMiss {
		t.Error("route:GET:/api should have been deleted")
	}
	if _, err := c.Get(ctx, "route:POST:/api"); err != cache.ErrCacheMiss {
		t.Error("route:POST:/api should have been deleted")
	}
	if _, err := c.Get(ctx, "other:key"); err == cache.ErrCacheMiss {
		t.Error("other:key should NOT have been deleted")
	}
}
