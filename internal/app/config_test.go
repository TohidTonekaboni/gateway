package app

import (
	"testing"
	"time"
)

func TestEnv_Default(t *testing.T) {
	t.Setenv("TEST_ENV_MISSING", "")
	if got := env("TEST_ENV_MISSING", "fallback"); got != "fallback" {
		t.Errorf("env() = %q; want fallback", got)
	}
}

func TestEnv_Override(t *testing.T) {
	t.Setenv("TEST_ENV_SET", "myvalue")
	if got := env("TEST_ENV_SET", "fallback"); got != "myvalue" {
		t.Errorf("env() = %q; want myvalue", got)
	}
}

func TestEnv_Whitespace(t *testing.T) {
	t.Setenv("TEST_ENV_SPACE", "  ")
	if got := env("TEST_ENV_SPACE", "fallback"); got != "fallback" {
		t.Errorf("env() = %q; want fallback (whitespace-only is treated as empty)", got)
	}
}

func TestBoolEnv(t *testing.T) {
	cases := []struct {
		value    string
		fallback bool
		want     bool
	}{
		{"true", false, true},
		{"false", true, false},
		{"1", false, true},
		{"0", true, false},
		{"TRUE", false, true},
		{"FALSE", true, false},
		{"invalid", false, false},
		{"", true, true},
		{"", false, false},
	}
	for _, tc := range cases {
		t.Setenv("BOOL_TEST_VAR", tc.value)
		got := boolEnv("BOOL_TEST_VAR", tc.fallback)
		if got != tc.want {
			t.Errorf("boolEnv(%q, %v) = %v; want %v", tc.value, tc.fallback, got, tc.want)
		}
	}
}

func TestIntEnv(t *testing.T) {
	cases := []struct {
		value    string
		fallback int
		want     int
	}{
		{"42", 0, 42},
		{"-1", 0, -1},
		{"0", 99, 0},
		{"abc", 7, 7},
		{"3.14", 7, 7},
		{"", 5, 5},
	}
	for _, tc := range cases {
		t.Setenv("INT_TEST_VAR", tc.value)
		got := intEnv("INT_TEST_VAR", tc.fallback)
		if got != tc.want {
			t.Errorf("intEnv(%q, %d) = %d; want %d", tc.value, tc.fallback, got, tc.want)
		}
	}
}

func TestDurationEnv(t *testing.T) {
	cases := []struct {
		value    string
		fallback time.Duration
		want     time.Duration
	}{
		{"10s", time.Second, 10 * time.Second},
		{"1m30s", 0, 90 * time.Second},
		{"500ms", 0, 500 * time.Millisecond},
		{"invalid", time.Minute, time.Minute},
		{"", 5 * time.Second, 5 * time.Second},
	}
	for _, tc := range cases {
		t.Setenv("DUR_TEST_VAR", tc.value)
		got := durationEnv("DUR_TEST_VAR", tc.fallback)
		if got != tc.want {
			t.Errorf("durationEnv(%q, %v) = %v; want %v", tc.value, tc.fallback, got, tc.want)
		}
	}
}

func TestCsvEnv(t *testing.T) {
	cases := []struct {
		value string
		want  []string
	}{
		{"a,b,c", []string{"a", "b", "c"}},
		{"single", []string{"single"}},
		{" a , b ", []string{"a", "b"}},
		{"", nil},
		{"   ", nil},
	}
	for _, tc := range cases {
		t.Setenv("CSV_TEST_VAR", tc.value)
		got := csvEnv("CSV_TEST_VAR")
		if len(got) != len(tc.want) {
			t.Errorf("csvEnv(%q) = %v; want %v", tc.value, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("csvEnv(%q)[%d] = %q; want %q", tc.value, i, got[i], tc.want[i])
			}
		}
	}
}

func TestCsvEnvDefault_UsedWhenEmpty(t *testing.T) {
	t.Setenv("CSV_DEFAULT_VAR", "")
	fallback := []string{"x", "y"}
	got := csvEnvDefault("CSV_DEFAULT_VAR", fallback)
	if len(got) != len(fallback) || got[0] != "x" || got[1] != "y" {
		t.Errorf("csvEnvDefault() = %v; want %v", got, fallback)
	}
}

func TestCsvEnvDefault_OverridesWhenSet(t *testing.T) {
	t.Setenv("CSV_DEFAULT_VAR2", "a,b")
	got := csvEnvDefault("CSV_DEFAULT_VAR2", []string{"x", "y"})
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("csvEnvDefault() = %v; want [a b]", got)
	}
}

func TestLoadConfig_Defaults(t *testing.T) {
	for _, key := range []string{
		"APP_NAME", "APP_ENV", "HTTP_ADDR", "METRICS_ADDR", "LOG_LEVEL",
		"SHUTDOWN_TIMEOUT", "REDIS_ADDR", "KAFKA_BROKERS", "KAFKA_TOPIC",
		"CIRCUIT_BREAKER_THRESHOLD", "CIRCUIT_BREAKER_TIMEOUT", "HEALTH_CHECK_INTERVAL",
	} {
		t.Setenv(key, "")
	}

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig() error: %v", err)
	}

	checks := []struct {
		name string
		got  interface{}
		want interface{}
	}{
		{"AppName", cfg.AppName, "ai-gateway"},
		{"Env", cfg.Env, "local"},
		{"HTTPAddr", cfg.HTTPAddr, ":8080"},
		{"MetricsAddr", cfg.MetricsAddr, ":9090"},
		{"LogLevel", cfg.LogLevel, "info"},
		{"RedisAddr", cfg.RedisAddr, "localhost:6379"},
		{"KafkaTopic", cfg.KafkaTopic, "gateway.events"},
		{"CBThreshold", cfg.CBThreshold, 5},
		{"ShutdownTTL", cfg.ShutdownTTL, 10 * time.Second},
		{"CBTimeout", cfg.CBTimeout, 30 * time.Second},
		{"HealthCheckInterval", cfg.HealthCheckInterval, 10 * time.Second},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v; want %v", c.name, c.got, c.want)
		}
	}
}

func TestLoadConfig_Overrides(t *testing.T) {
	t.Setenv("APP_NAME", "mygateway")
	t.Setenv("HTTP_ADDR", ":9999")
	t.Setenv("CIRCUIT_BREAKER_THRESHOLD", "10")
	t.Setenv("HEALTH_CHECK_INTERVAL", "30s")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig() error: %v", err)
	}

	if cfg.AppName != "mygateway" {
		t.Errorf("AppName = %q; want mygateway", cfg.AppName)
	}
	if cfg.HTTPAddr != ":9999" {
		t.Errorf("HTTPAddr = %q; want :9999", cfg.HTTPAddr)
	}
	if cfg.CBThreshold != 10 {
		t.Errorf("CBThreshold = %d; want 10", cfg.CBThreshold)
	}
	if cfg.HealthCheckInterval != 30*time.Second {
		t.Errorf("HealthCheckInterval = %v; want 30s", cfg.HealthCheckInterval)
	}
}
