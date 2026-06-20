package app

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppName     string
	Env         string
	HTTPAddr    string
	MetricsAddr string
	LogLevel    string

	ShutdownTTL time.Duration

	MaxBodyBytes int // Fiber BodyLimit; 0 = use Fiber's default (4MB)

	PostgresDSN string

	RedisAddr string

	KafkaBrokers []string
	KafkaTopic   string

	ElasticsearchEnabled   bool
	ElasticsearchAddresses []string
	ElasticsearchUsername  string
	ElasticsearchPassword  string

	JWTJwksURL  string
	JWTIssuer   string
	JWTAudience string

	CBThreshold         int
	CBTimeout           time.Duration
	HealthCheckInterval time.Duration
}

func LoadConfig() (Config, error) {
	cfg := Config{
		AppName:                env("APP_NAME", "ai-gateway"),
		Env:                    env("APP_ENV", "local"),
		HTTPAddr:               env("HTTP_ADDR", ":8080"),
		MetricsAddr:            env("METRICS_ADDR", ":9090"),
		LogLevel:               env("LOG_LEVEL", "info"),
		ShutdownTTL:            durationEnv("SHUTDOWN_TIMEOUT", 10*time.Second),
		MaxBodyBytes:           intEnv("MAX_BODY_BYTES", 4*1024*1024),
		PostgresDSN:            os.Getenv("POSTGRES_DSN"),
		RedisAddr:              env("REDIS_ADDR", "localhost:6379"),
		KafkaBrokers:           csvEnv("KAFKA_BROKERS"),
		KafkaTopic:             env("KAFKA_TOPIC", "gateway.events"),
		ElasticsearchEnabled:   boolEnv("ELASTICSEARCH_ENABLED", true),
		ElasticsearchAddresses: csvEnvDefault("ELASTICSEARCH_ADDRESSES", []string{"http://localhost:9200"}),
		ElasticsearchUsername:  os.Getenv("ELASTICSEARCH_USERNAME"),
		ElasticsearchPassword:  os.Getenv("ELASTICSEARCH_PASSWORD"),
		JWTJwksURL:             os.Getenv("JWT_JWKS_URL"),
		JWTIssuer:              os.Getenv("JWT_ISSUER"),
		JWTAudience:            os.Getenv("JWT_AUDIENCE"),
		CBThreshold:            intEnv("CIRCUIT_BREAKER_THRESHOLD", 5),
		CBTimeout:              durationEnv("CIRCUIT_BREAKER_TIMEOUT", 30*time.Second),
		HealthCheckInterval:    durationEnv("HEALTH_CHECK_INTERVAL", 10*time.Second),
	}
	return cfg, nil
}

func env(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func boolEnv(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func intEnv(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func csvEnv(key string) []string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	for i, p := range parts {
		parts[i] = strings.TrimSpace(p)
	}
	return parts
}

func csvEnvDefault(key string, fallback []string) []string {
	result := csvEnv(key)
	if result == nil {
		return fallback
	}
	return result
}
