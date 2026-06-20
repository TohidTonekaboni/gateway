package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v7"
	"go.uber.org/zap"
)

const ilmPolicyName = "gateway-logs"

// IndexName converts a Kafka topic name and timestamp to a daily ES index name.
// "gateway.access" at 2026-06-02 → "gateway-access-2026.06.02"
func IndexName(topic string, t time.Time) string {
	base := strings.ReplaceAll(topic, ".", "-")
	return fmt.Sprintf("%s-%s", base, t.UTC().Format("2006.01.02"))
}

// EnsureILMPolicy creates the ILM lifecycle policy on startup if absent.
// Errors are logged and swallowed — the gateway continues without ILM.
func EnsureILMPolicy(ctx context.Context, es *elasticsearch.Client, log *zap.Logger) {
	policy := map[string]any{
		"policy": map[string]any{
			"phases": map[string]any{
				"hot": map[string]any{
					"min_age": "0ms",
					"actions": map[string]any{
						"rollover": map[string]any{
							"max_size": "30gb",
							"max_age":  "1d",
						},
					},
				},
				"warm": map[string]any{
					"min_age": "7d",
					"actions": map[string]any{"readonly": map[string]any{}},
				},
				"cold": map[string]any{
					"min_age": "30d",
					"actions": map[string]any{"freeze": map[string]any{}},
				},
				"delete": map[string]any{
					"min_age": "90d",
					"actions": map[string]any{"delete": map[string]any{}},
				},
			},
		},
	}
	body, _ := json.Marshal(policy)
	res, err := es.ILM.PutLifecycle(
		ilmPolicyName,
		es.ILM.PutLifecycle.WithContext(ctx),
		es.ILM.PutLifecycle.WithBody(bytes.NewReader(body)),
	)
	if err != nil {
		log.Warn("ILM policy setup skipped", zap.Error(err))
		return
	}
	defer res.Body.Close()
	if res.IsError() {
		log.Warn("ILM policy setup failed", zap.String("status", res.Status()))
	} else {
		log.Info("ILM policy ensured", zap.String("policy", ilmPolicyName))
	}
}

// EnsureIndexTemplate creates a legacy index template for a topic if absent.
// Errors are logged and swallowed.
func EnsureIndexTemplate(ctx context.Context, es *elasticsearch.Client, topic string, log *zap.Logger) {
	base := strings.ReplaceAll(topic, ".", "-")
	pattern := base + "-*"
	name := base + "-template"

	tmpl := map[string]any{
		"index_patterns": []string{pattern},
		"settings": map[string]any{
			"number_of_shards":               1,
			"number_of_replicas":             1,
			"index.lifecycle.name":           ilmPolicyName,
			"index.lifecycle.rollover_alias": base,
		},
		"mappings": buildMappings(topic),
	}
	body, _ := json.Marshal(tmpl)

	res, err := es.Indices.PutTemplate(
		name,
		bytes.NewReader(body),
		es.Indices.PutTemplate.WithContext(ctx),
	)
	if err != nil {
		log.Warn("index template setup skipped", zap.String("topic", topic), zap.Error(err))
		return
	}
	defer res.Body.Close()
	if res.IsError() {
		log.Warn("index template setup failed", zap.String("topic", topic), zap.String("status", res.Status()))
	} else {
		log.Info("index template ensured", zap.String("topic", topic))
	}
}

func buildMappings(topic string) map[string]any {
	// common fields for all gateway log topics
	props := map[string]any{
		"request_id": map[string]any{"type": "keyword"},
		"tenant_id":  map[string]any{"type": "keyword"},
		"method":     map[string]any{"type": "keyword"},
		"path":       map[string]any{"type": "keyword"},
		"timestamp":  map[string]any{"type": "date"},
	}

	switch topic {
	case "gateway.access":
		props["upstream"] = map[string]any{"type": "keyword"}
		props["status_code"] = map[string]any{"type": "integer"}
		props["latency_ms"] = map[string]any{"type": "long"}
		props["rate_limited"] = map[string]any{"type": "boolean"}
		props["auth_method"] = map[string]any{"type": "keyword"}
		props["ua_type"] = map[string]any{"type": "keyword"}
		props["client_ip"] = map[string]any{"type": "ip"}
		props["country"] = map[string]any{"type": "keyword"}

	case "gateway.errors":
		props["upstream"] = map[string]any{"type": "keyword"}
		props["status_code"] = map[string]any{"type": "integer"}
		props["error"] = map[string]any{"type": "text"}
		props["client_ip"] = map[string]any{"type": "ip"}
		props["country"] = map[string]any{"type": "keyword"}
	}

	return map[string]any{"properties": props}
}
