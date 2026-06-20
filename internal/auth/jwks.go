package auth

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"sync"
	"time"

	"gateway/internal/cache"
)

type jwksKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	N   string `json:"n"`
	E   string `json:"e"`
}

type jwksDoc struct {
	Keys []jwksKey `json:"keys"`
}

// JWKSClient fetches RSA public keys from a JWKS endpoint and caches them.
type JWKSClient struct {
	url   string
	iss   string
	cache *cache.Cache

	mu   sync.RWMutex
	keys map[string]*rsa.PublicKey
}

func NewJWKSClient(url, iss string, c *cache.Cache) *JWKSClient {
	return &JWKSClient{url: url, iss: iss, cache: c, keys: make(map[string]*rsa.PublicKey)}
}

// Start loads keys immediately and schedules a background refresh every 10 minutes.
func (j *JWKSClient) Start(ctx context.Context) error {
	if j.url == "" {
		return nil
	}
	if err := j.refresh(ctx); err != nil {
		return err
	}
	go j.loop(ctx)
	return nil
}

func (j *JWKSClient) loop(ctx context.Context) {
	t := time.NewTicker(10 * time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = j.refresh(ctx)
		}
	}
}

func (j *JWKSClient) refresh(ctx context.Context) error {
	cacheKey := "jwks:" + j.iss
	var doc jwksDoc
	if hit, _ := j.cache.GetJSON(ctx, cacheKey, &doc); hit {
		j.apply(doc)
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, j.url, nil)
	if err != nil {
		return fmt.Errorf("jwks request: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("jwks fetch: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return fmt.Errorf("jwks read: %w", err)
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return fmt.Errorf("jwks parse: %w", err)
	}

	j.apply(doc)
	_ = j.cache.SetJSON(ctx, cacheKey, doc, 600*time.Second)
	return nil
}

func (j *JWKSClient) apply(doc jwksDoc) {
	m := make(map[string]*rsa.PublicKey, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Kty != "RSA" {
			continue
		}
		pub, err := rsaPublicKey(k.N, k.E)
		if err != nil {
			continue
		}
		m[k.Kid] = pub
	}
	j.mu.Lock()
	j.keys = m
	j.mu.Unlock()
}

// GetPublicKey returns the RSA key for kid, triggering a one-shot refresh on miss.
func (j *JWKSClient) GetPublicKey(kid string) (*rsa.PublicKey, error) {
	j.mu.RLock()
	k, ok := j.keys[kid]
	j.mu.RUnlock()
	if ok {
		return k, nil
	}
	// Key rotation: try a fresh fetch once.
	if j.url != "" {
		_ = j.refresh(context.Background())
		j.mu.RLock()
		k, ok = j.keys[kid]
		j.mu.RUnlock()
		if ok {
			return k, nil
		}
	}
	return nil, fmt.Errorf("jwks: public key not found for kid %q", kid)
}

func rsaPublicKey(nB64, eB64 string) (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(nB64)
	if err != nil {
		return nil, fmt.Errorf("decode n: %w", err)
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(eB64)
	if err != nil {
		return nil, fmt.Errorf("decode e: %w", err)
	}
	return &rsa.PublicKey{
		N: new(big.Int).SetBytes(nBytes),
		E: int(new(big.Int).SetBytes(eBytes).Int64()),
	}, nil
}
