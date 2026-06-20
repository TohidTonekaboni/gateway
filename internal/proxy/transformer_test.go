package proxy

import (
	"testing"

	"github.com/valyala/fasthttp"
)

func TestStripPrefix(t *testing.T) {
	cases := []struct {
		path, prefix, want string
	}{
		{"/api/users", "/api", "/users"},
		{"/api/users/123", "/api", "/users/123"},
		{"/api", "/api", "/"},
		{"/other/path", "/api", "/other/path"},
		{"/api/users", "", "/api/users"},
		{"/api/users", "/", "/api/users"},
		// prefix longer than path — no match, path is returned unchanged
		{"/api", "/api/v1", "/api"},
		// path equals prefix + trailing slash
		{"/api/", "/api", "/"},
	}
	for _, tc := range cases {
		got := StripPrefix(tc.path, tc.prefix)
		if got != tc.want {
			t.Errorf("StripPrefix(%q, %q) = %q; want %q", tc.path, tc.prefix, got, tc.want)
		}
	}
}

func TestStripPrefix_SlashResult(t *testing.T) {
	// When everything after the prefix is stripped, result must be "/"
	got := StripPrefix("/prefix", "/prefix")
	if got != "/" {
		t.Errorf("StripPrefix(%q, %q) = %q; want /", "/prefix", "/prefix", got)
	}
}

func TestStripPrefix_EnsuresLeadingSlash(t *testing.T) {
	// TrimPrefix leaves no leading slash if prefix ends at a non-slash boundary
	// e.g. StripPrefix("/api/v1", "/api/") → TrimPrefix gives "v1" → should become "/v1"
	got := StripPrefix("/api/v1", "/api/")
	if got == "" || got[0] != '/' {
		t.Errorf("StripPrefix result %q must start with /", got)
	}
}

func TestInjectHeaders(t *testing.T) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	InjectHeaders(req, map[string]string{
		"X-Tenant-ID":  "tenant1",
		"X-Request-ID": "req123",
	})

	if got := string(req.Header.Peek("X-Tenant-ID")); got != "tenant1" {
		t.Errorf("X-Tenant-ID = %q; want tenant1", got)
	}
	if got := string(req.Header.Peek("X-Request-ID")); got != "req123" {
		t.Errorf("X-Request-ID = %q; want req123", got)
	}
}

func TestInjectHeaders_Empty(t *testing.T) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	// Should not panic on empty map
	InjectHeaders(req, map[string]string{})
}

func TestInjectHeaders_Overwrite(t *testing.T) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	req.Header.Set("X-Custom", "original")
	InjectHeaders(req, map[string]string{"X-Custom": "overwritten"})

	if got := string(req.Header.Peek("X-Custom")); got != "overwritten" {
		t.Errorf("X-Custom = %q; want overwritten", got)
	}
}

func TestRemoveHopByHopRequestHeaders(t *testing.T) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	for _, h := range hopByHopHeaders {
		req.Header.Set(h, "value")
	}
	req.Header.Set("X-Custom-Keep", "keep")

	RemoveHopByHopRequestHeaders(req)

	for _, h := range hopByHopHeaders {
		if v := string(req.Header.Peek(h)); v != "" {
			t.Errorf("hop-by-hop header %q not removed; got %q", h, v)
		}
	}
	if got := string(req.Header.Peek("X-Custom-Keep")); got != "keep" {
		t.Errorf("X-Custom-Keep = %q; want keep (non-hop-by-hop must survive)", got)
	}
}

func TestRemoveHopByHopResponseHeaders(t *testing.T) {
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)

	for _, h := range hopByHopHeaders {
		resp.Header.Set(h, "value")
	}
	resp.Header.Set("X-Custom-Keep", "keep")

	RemoveHopByHopResponseHeaders(resp)

	for _, h := range hopByHopHeaders {
		if v := string(resp.Header.Peek(h)); v != "" {
			t.Errorf("hop-by-hop response header %q not removed; got %q", h, v)
		}
	}
	if got := string(resp.Header.Peek("X-Custom-Keep")); got != "keep" {
		t.Errorf("X-Custom-Keep = %q; want keep", got)
	}
}
