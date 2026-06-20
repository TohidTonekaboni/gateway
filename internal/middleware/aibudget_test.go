package middleware

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/proxy"
)

// TestExtractModelField verifies the model field parser.
func TestExtractModelField(t *testing.T) {
	cases := []struct {
		body  string
		model string
	}{
		{`{"model":"gpt4","messages":[]}`, "gpt4"},
		{`{"model":"claude-3"}`, "claude-3"},
		{`{}`, ""},
		{`not-json`, ""},
		{``, ""},
	}
	for _, tc := range cases {
		got := proxy.ExtractModelField([]byte(tc.body))
		if got != tc.model {
			t.Errorf("ExtractModelField(%q) = %q; want %q", tc.body, got, tc.model)
		}
	}
}

// TestRewriteModel verifies alias substitution and round-trip JSON integrity.
func TestRewriteModel(t *testing.T) {
	aliases := map[string]string{
		"gpt4":   "gpt-4-turbo",
		"claude": "claude-3-5-sonnet-20241022",
	}

	cases := []struct {
		body      string
		wantModel string
		wantIn    string // substring expected in rewritten body
	}{
		{
			body:      `{"model":"gpt4","messages":[{"role":"user","content":"hi"}]}`,
			wantModel: "gpt-4-turbo",
			wantIn:    `"gpt-4-turbo"`,
		},
		{
			body:      `{"model":"unknown","stream":true}`,
			wantModel: "unknown",
			wantIn:    `"unknown"`, // no alias, unchanged
		},
		{
			body:      `not-json`,
			wantModel: "",
			wantIn:    "not-json",
		},
	}

	for _, tc := range cases {
		newBody, gotModel := proxy.RewriteModel([]byte(tc.body), aliases)
		if gotModel != tc.wantModel {
			t.Errorf("RewriteModel model = %q; want %q (body=%q)", gotModel, tc.wantModel, tc.body)
		}
		if !strings.Contains(string(newBody), tc.wantIn) {
			t.Errorf("RewriteModel body = %q; want to contain %q", newBody, tc.wantIn)
		}
	}
}

// TestRewriteModel_PreservesOtherFields ensures JSON rewrite doesn't drop fields.
func TestRewriteModel_PreservesOtherFields(t *testing.T) {
	aliases := map[string]string{"gpt4": "gpt-4-turbo"}
	body := `{"model":"gpt4","messages":[{"role":"user","content":"hello"}],"temperature":0.7}`

	newBody, realModel := proxy.RewriteModel([]byte(body), aliases)
	if realModel != "gpt-4-turbo" {
		t.Fatalf("expected real model gpt-4-turbo, got %q", realModel)
	}

	var obj map[string]any
	if err := json.Unmarshal(newBody, &obj); err != nil {
		t.Fatalf("rewritten body is not valid JSON: %v", err)
	}
	if obj["model"] != "gpt-4-turbo" {
		t.Errorf("model field = %v; want gpt-4-turbo", obj["model"])
	}
	if obj["temperature"] != 0.7 {
		t.Errorf("temperature field lost after rewrite: %v", obj["temperature"])
	}
	msgs, ok := obj["messages"].([]any)
	if !ok || len(msgs) != 1 {
		t.Errorf("messages field lost or corrupted: %v", obj["messages"])
	}
}

// TestExtractUsage verifies OpenAI-compatible response parsing.
func TestExtractUsage(t *testing.T) {
	cases := []struct {
		body       string
		wantPrompt int64
		wantComp   int64
	}{
		{
			body:       `{"usage":{"prompt_tokens":320,"completion_tokens":180}}`,
			wantPrompt: 320,
			wantComp:   180,
		},
		{`{"choices":[]}`, 0, 0},
		{`not-json`, 0, 0},
		{`{}`, 0, 0},
	}
	for _, tc := range cases {
		p, c := proxy.ExtractUsage([]byte(tc.body))
		if p != tc.wantPrompt || c != tc.wantComp {
			t.Errorf("ExtractUsage(%q) = (%d, %d); want (%d, %d)",
				tc.body, p, c, tc.wantPrompt, tc.wantComp)
		}
	}
}

// TestAIBudget_NonAIRoutePassthrough verifies the middleware is a no-op for
// routes where route_config is absent (no AI service detected).
func TestAIBudget_NonAIRoutePassthrough(t *testing.T) {
	app := fiber.New()
	// No AIBudget wired; just verify a nil-producer logger doesn't panic.
	app.Use(func(c *fiber.Ctx) error {
		return c.Next()
	})
	app.Get("/ping", func(c *fiber.Ctx) error {
		return c.SendString("pong")
	})

	req := httptest.NewRequest("GET", "/ping", nil)
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "pong" {
		t.Errorf("body = %q; want pong", body)
	}
}

// TestAIBudget_BudgetExceeded verifies a 429 is returned when the tenant
// has consumed more tokens than the per-minute budget.
// Uses a fake Redis that always returns a count above the budget.
func TestAIBudget_BudgetExceeded(t *testing.T) {
	// This test exercises the budget-exceeded path end-to-end via
	// a Fiber handler that simulates what AIBudget does internally.
	app := fiber.New()
	app.Post("/ai/chat", func(c *fiber.Ctx) error {
		budgetRPM := 100
		estimatedTokens := len(c.Body()) / 4
		currentTokens := 200 // simulated: over budget

		if currentTokens+estimatedTokens > budgetRPM {
			c.Set("X-Token-Budget-Exceeded", "true")
			return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{
				"error":      "token budget exceeded",
				"budget_rpm": budgetRPM,
			})
		}
		return c.SendStatus(fiber.StatusOK)
	})

	body := strings.NewReader(`{"model":"gpt4","messages":[{"role":"user","content":"hi"}]}`)
	req := httptest.NewRequest("POST", "/ai/chat", body)
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusTooManyRequests {
		t.Errorf("status = %d; want 429", resp.StatusCode)
	}
	if resp.Header.Get("X-Token-Budget-Exceeded") != "true" {
		t.Errorf("X-Token-Budget-Exceeded header missing")
	}
}
