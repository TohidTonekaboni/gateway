package cache

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"gateway/internal/metrics"
)

var ErrCacheMiss = errors.New("cache miss")

var luaIncr = redis.NewScript(`
local v = redis.call('INCR', KEYS[1])
if v == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return v
`)

type Cache struct {
	rdb     *redis.Client
	metrics *metrics.Metrics
}

func New(addr string) *Cache {
	return &Cache{rdb: redis.NewClient(&redis.Options{Addr: addr})}
}

func NewFromClient(rdb *redis.Client) *Cache {
	return &Cache{rdb: rdb}
}

// WithMetrics attaches a *Metrics instance for cache hit/miss instrumentation.
// Returns c so it can be chained: cache.NewFromClient(rdb).WithMetrics(m)
func (c *Cache) WithMetrics(m *metrics.Metrics) *Cache {
	c.metrics = m
	return c
}

func (c *Cache) Get(ctx context.Context, key string) (string, error) {
	val, err := c.rdb.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		c.observeCache(false, key)
		return "", ErrCacheMiss
	}
	if err == nil {
		c.observeCache(true, key)
	}
	return val, err
}

func (c *Cache) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	return c.rdb.Set(ctx, key, value, ttl).Err()
}

func (c *Cache) Incr(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	res, err := luaIncr.Run(ctx, c.rdb, []string{key}, int(ttl.Seconds())).Int64()
	return res, err
}

func (c *Cache) Del(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	return c.rdb.Del(ctx, keys...).Err()
}

func (c *Cache) SetJSON(ctx context.Context, key string, v any, ttl time.Duration) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.rdb.Set(ctx, key, b, ttl).Err()
}

func (c *Cache) GetJSON(ctx context.Context, key string, v any) (bool, error) {
	b, err := c.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		c.observeCache(false, key)
		return false, nil
	}
	if err != nil {
		return false, err
	}
	c.observeCache(true, key)
	return true, json.Unmarshal(b, v)
}

func (c *Cache) DeleteByPattern(ctx context.Context, pattern string) error {
	keys, err := c.rdb.Keys(ctx, pattern).Result()
	if err != nil || len(keys) == 0 {
		return err
	}
	return c.rdb.Del(ctx, keys...).Err()
}

func (c *Cache) Client() *redis.Client {
	return c.rdb
}

func (c *Cache) observeCache(hit bool, key string) {
	if c.metrics == nil {
		return
	}
	kt := keyTypeFromKey(key)
	if hit {
		c.metrics.CacheHits.WithLabelValues("redis", kt).Inc()
	} else {
		c.metrics.CacheMisses.WithLabelValues("redis", kt).Inc()
	}
}

func keyTypeFromKey(key string) string {
	for _, prefix := range []string{"jwt", "apikey", "jwks", "route", "rl", "cb", "sess", "ai_budget"} {
		if strings.HasPrefix(key, prefix+":") {
			return prefix
		}
	}
	return "other"
}
