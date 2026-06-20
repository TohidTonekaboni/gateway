package logging

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestIndexName(t *testing.T) {
	cases := []struct {
		topic string
		t     time.Time
		want  string
	}{
		{
			topic: "gateway.access",
			t:     time.Date(2026, 6, 2, 15, 30, 0, 0, time.UTC),
			want:  "gateway-access-2026.06.02",
		},
		{
			topic: "gateway.errors",
			t:     time.Date(2026, 1, 9, 0, 0, 0, 0, time.UTC),
			want:  "gateway-errors-2026.01.09",
		},
	}
	for _, tc := range cases {
		if got := IndexName(tc.topic, tc.t); got != tc.want {
			t.Errorf("IndexName(%q, %v) = %q; want %q", tc.topic, tc.t, got, tc.want)
		}
	}
}

func TestClassifyUA(t *testing.T) {
	cases := []struct {
		ua   string
		want string
	}{
		{"Mozilla/5.0 (compatible; Googlebot/2.1)", "bot"},
		{"curl/7.68.0", "bot"},
		{"python-requests/2.28.0", "bot"},
		{"Go-http-client/1.1", "bot"},
		{"Mozilla/5.0 (iPhone; CPU iPhone OS 14_0)", "mobile"},
		{"Mozilla/5.0 (Linux; Android 10; SM-G975F)", "mobile"},
		{"Mozilla/5.0 (Windows NT 10.0) AppleWebKit/537.36 Chrome/91.0", "browser"},
		{"Mozilla/5.0 (Macintosh; Intel Mac OS X) Safari/605", "browser"},
		{"", "other"},
		{"CustomClient/1.0", "other"},
	}
	for _, tc := range cases {
		if got := classifyUA(tc.ua); got != tc.want {
			t.Errorf("classifyUA(%q) = %q; want %q", tc.ua, got, tc.want)
		}
	}
}

func TestBuildBulkBody_Format(t *testing.T) {
	batch := []enrichedMsg{
		{
			index: "gateway-access-2026.06.02",
			doc:   map[string]any{"request_id": "abc", "status_code": 200},
		},
		{
			index: "gateway-errors-2026.06.02",
			doc:   map[string]any{"request_id": "def", "status_code": 503},
		},
	}
	body, err := buildBulkBody(batch)
	if err != nil {
		t.Fatal(err)
	}
	// Each doc should produce 2 lines (meta + body), so 4 lines total.
	lines := 0
	for _, b := range body {
		if b == '\n' {
			lines++
		}
	}
	if lines != 4 {
		t.Errorf("bulk body: expected 4 newlines (meta+doc per item), got %d\nbody:\n%s", lines, body)
	}
}

func TestBuildBulkBody_ContainsIndex(t *testing.T) {
	batch := []enrichedMsg{
		{index: "gateway-access-2026.06.02", doc: map[string]any{"k": "v"}},
	}
	body, err := buildBulkBody(batch)
	if err != nil {
		t.Fatal(err)
	}
	if !containsStr(string(body), "gateway-access-2026.06.02") {
		t.Errorf("bulk body does not contain the index name:\n%s", body)
	}
}

func TestNew_NilBrokers_ReturnsNil(t *testing.T) {
	s, err := New(Config{Brokers: nil})
	if err != nil {
		t.Fatal(err)
	}
	if s != nil {
		t.Error("New with empty brokers should return nil")
	}
	// Nil-safe calls must not panic.
	s.Start(nil) //nolint:staticcheck
	s.Close()
}

func TestEnrich_BadJSON_DoesNotPanic(t *testing.T) {
	s := &Shipper{}
	msg := kafka.Message{Value: []byte("not-json"), Topic: "gateway.access"}
	em := s.enrich(msg)
	if em.doc == nil {
		t.Error("enrich: doc should not be nil even for bad JSON")
	}
	if _, ok := em.doc["raw"]; !ok {
		t.Error("enrich: bad JSON doc should contain 'raw' fallback key")
	}
}

func TestEnrich_TimestampParsed(t *testing.T) {
	s := &Shipper{}
	ts := time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC)
	value, _ := json.Marshal(map[string]any{
		"request_id": "x",
		"timestamp":  ts.Format(time.RFC3339Nano),
	})
	em := s.enrich(kafka.Message{Value: value, Topic: "gateway.access"})
	if em.index != "gateway-access-2026.03.15" {
		t.Errorf("index = %q; want gateway-access-2026.03.15", em.index)
	}
}

func TestEnrich_UAClassified(t *testing.T) {
	s := &Shipper{}
	value, _ := json.Marshal(map[string]any{
		"user_agent": "Mozilla/5.0 (iPhone; CPU iPhone OS)",
		"timestamp":  time.Now().Format(time.RFC3339Nano),
	})
	em := s.enrich(kafka.Message{Value: value, Topic: "gateway.access"})
	if em.doc["ua_type"] != "mobile" {
		t.Errorf("ua_type = %v; want mobile", em.doc["ua_type"])
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func containsStr(s, sub string) bool {
	return strings.Contains(s, sub)
}
