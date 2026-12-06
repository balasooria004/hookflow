package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func lookupFrom(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

// requiredEnv is the minimum configuration for the worker.
func requiredEnv() map[string]string {
	return map[string]string{
		"DATABASE_URL":   "postgres://u:p@localhost:5432/hookflow",
		"REDIS_URL":      "redis://localhost:6379/0",
		"ENCRYPTION_KEY": testEncKey,
	}
}

const (
	testJWTSecret = "a-test-jwt-secret-that-is-at-least-32-bytes"
	// base64 of 32 bytes
	testEncKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
	// base64("dev-only-encryption-key-32bytes!") — the .env.example placeholder
	devEncKey = "ZGV2LW9ubHktZW5jcnlwdGlvbi1rZXktMzJieXRlcyE="
)

func apiEnv() map[string]string {
	env := requiredEnv()
	env["JWT_SECRET"] = testJWTSecret
	return env
}

func TestSecretsPerComponent(t *testing.T) {
	env := requiredEnv()
	delete(env, "ENCRYPTION_KEY")
	_, err := Load(lookupFrom(env), ComponentAPI)
	if err == nil || !strings.Contains(err.Error(), "JWT_SECRET") || !strings.Contains(err.Error(), "ENCRYPTION_KEY") {
		t.Fatalf("api: expected missing secret errors, got %v", err)
	}
	// The worker needs the encryption key (to sign deliveries) but not the JWT secret.
	_, err = Load(lookupFrom(env), ComponentWorker)
	if err == nil || !strings.Contains(err.Error(), "ENCRYPTION_KEY") || strings.Contains(err.Error(), "JWT_SECRET") {
		t.Fatalf("worker: expected only ENCRYPTION_KEY error, got %v", err)
	}
	if _, err := Load(lookupFrom(requiredEnv()), ComponentWorker); err != nil {
		t.Fatalf("worker: %v", err)
	}
}

func TestWorkerConfig(t *testing.T) {
	cfg, err := Load(lookupFrom(requiredEnv()), ComponentWorker)
	if err != nil {
		t.Fatal(err)
	}
	w := cfg.Worker
	if w.Concurrency != 20 || w.DeliveryTimeout != 10*time.Second || w.LeaseDuration != time.Minute ||
		w.StreamName != "hookflow:deliveries" || w.StreamGroup != "hookflow-workers" || w.RedispatchAfter != 30*time.Second {
		t.Fatalf("defaults: %+v", w)
	}
	cases := map[string]map[string]string{
		"lease shorter than timeout": {"DELIVERY_TIMEOUT": "30s", "LEASE_DURATION": "35s"},
		"zero concurrency":           {"WORKER_CONCURRENCY": "0"},
		"huge batch":                 {"RELAY_BATCH_SIZE": "100000"},
		"tiny redispatch":            {"REDISPATCH_AFTER": "10ms"},
		"tiny stream cap":            {"STREAM_MAX_LEN": "10"},
		"reclaim shorter than lease": {"LEASE_DURATION": "60s", "RECLAIM_MIN_IDLE": "30s"},
		"reaper too fast":            {"REAPER_INTERVAL": "1ms"},
		"prod without metrics token": {"ENVIRONMENT": "production"},
		"zero audit retention":       {"AUDIT_RETENTION_DAYS": "0"},
		"prod placeholder key":       {"ENVIRONMENT": "production", "ENCRYPTION_KEY": devEncKey},
	}
	for name, overrides := range cases {
		t.Run(name, func(t *testing.T) {
			env := requiredEnv()
			for k, v := range overrides {
				env[k] = v
			}
			if _, err := Load(lookupFrom(env), ComponentWorker); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestAPIConfig(t *testing.T) {
	env := apiEnv()
	env["SSRF_ALLOWED_CIDRS"] = "172.16.0.0/12, 10.1.2.3/8"
	env["ALLOW_INSECURE_HTTP"] = "true"
	cfg, err := Load(lookupFrom(env), ComponentAPI)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Security.EncryptionKey) != 32 || string(cfg.Auth.JWTSecret) != testJWTSecret {
		t.Fatal("secrets not loaded")
	}
	if !cfg.Security.AllowInsecureHTTP || len(cfg.Security.AllowedDestinationCIDRs) != 2 {
		t.Fatalf("security = %+v", cfg.Security)
	}
	if got := cfg.Security.AllowedDestinationCIDRs[1].String(); got != "10.0.0.0/8" {
		t.Fatalf("CIDR not masked: %s", got)
	}
	if cfg.Auth.BcryptCost != 12 || cfg.Auth.TokenTTL != time.Hour || cfg.Events.MaxPayloadBytes != 256*1024 {
		t.Fatalf("defaults: %+v %+v", cfg.Auth, cfg.Events)
	}
}

func TestAPIConfigRejectsWeakValues(t *testing.T) {
	cases := map[string]map[string]string{
		"short jwt secret":    {"JWT_SECRET": "short"},
		"key not base64":      {"ENCRYPTION_KEY": "not base64!"},
		"key wrong length":    {"ENCRYPTION_KEY": "c2hvcnQ="},
		"bad cidr":            {"SSRF_ALLOWED_CIDRS": "10.0.0.0/33"},
		"bad bool":            {"ALLOW_INSECURE_HTTP": "maybe"},
		"ttl too long":        {"JWT_TTL": "48h"},
		"payload limit tiny":  {"MAX_EVENT_PAYLOAD_BYTES": "10"},
		"prod placeholder":    {"ENVIRONMENT": "production", "ENCRYPTION_KEY": devEncKey},
		"prod dev jwt":        {"ENVIRONMENT": "production", "JWT_SECRET": "dev-only-change-me-0123456789abcdef"},
		"prod insecure http":  {"ENVIRONMENT": "production", "ALLOW_INSECURE_HTTP": "true"},
		"prod weak bcrypt":    {"ENVIRONMENT": "production", "BCRYPT_COST": "6"},
		"short metrics token": {"METRICS_TOKEN": "short"},
		"bad proxy cidr":      {"TRUSTED_PROXY_CIDRS": "10.0.0.0/99"},
		"zero login limit":    {"LOGIN_RATE_LIMIT": "0"},
	}
	for name, overrides := range cases {
		t.Run(name, func(t *testing.T) {
			env := apiEnv()
			for k, v := range overrides {
				env[k] = v
			}
			if _, err := Load(lookupFrom(env), ComponentAPI); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(lookupFrom(requiredEnv()), ComponentWorker)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Environment != EnvDevelopment {
		t.Errorf("Environment = %q, want development", cfg.Environment)
	}
	if cfg.HTTP.Addr != ":8080" {
		t.Errorf("HTTP.Addr = %q", cfg.HTTP.Addr)
	}
	if cfg.Postgres.MaxConns != 20 || cfg.Postgres.MinConns != 2 {
		t.Errorf("pool sizes = %d/%d", cfg.Postgres.MaxConns, cfg.Postgres.MinConns)
	}
	if cfg.Log.Level != slog.LevelInfo || cfg.Log.Format != "json" {
		t.Errorf("log = %v/%s", cfg.Log.Level, cfg.Log.Format)
	}
	if cfg.Worker.ID == "" {
		t.Error("Worker.ID must default to a non-empty value")
	}
}

func TestLoadOverrides(t *testing.T) {
	env := requiredEnv()
	env["ENVIRONMENT"] = "production"
	env["METRICS_TOKEN"] = "a-metrics-token-of-sufficient-length"
	env["LOG_LEVEL"] = "debug"
	env["LOG_FORMAT"] = "text"
	env["HTTP_ADDR"] = ":9000"
	env["SHUTDOWN_TIMEOUT"] = "45s"
	env["DB_MAX_CONNS"] = "50"
	env["WORKER_ID"] = "worker-a"

	cfg, err := Load(lookupFrom(env), ComponentWorker)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Environment != EnvProduction || cfg.Log.Level != slog.LevelDebug || cfg.Log.Format != "text" {
		t.Errorf("unexpected env/log: %+v %+v", cfg.Environment, cfg.Log)
	}
	if cfg.HTTP.Addr != ":9000" || cfg.HTTP.ShutdownTimeout != 45*time.Second {
		t.Errorf("unexpected http: %+v", cfg.HTTP)
	}
	if cfg.Postgres.MaxConns != 50 || cfg.Worker.ID != "worker-a" {
		t.Errorf("unexpected pool/worker: %d %q", cfg.Postgres.MaxConns, cfg.Worker.ID)
	}
}

func TestLoadReportsAllErrors(t *testing.T) {
	env := map[string]string{
		"ENVIRONMENT":      "staging",
		"LOG_FORMAT":       "xml",
		"DB_MAX_CONNS":     "many",
		"SHUTDOWN_TIMEOUT": "soon",
	}
	_, err := Load(lookupFrom(env), ComponentWorker)
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"DATABASE_URL", "REDIS_URL", "ENVIRONMENT", "LOG_FORMAT", "DB_MAX_CONNS", "SHUTDOWN_TIMEOUT"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	cases := map[string]map[string]string{
		"min conns above max":       {"DB_MAX_CONNS": "2", "DB_MIN_CONNS": "5"},
		"zero max conns":            {"DB_MAX_CONNS": "0"},
		"negative duration":         {"HTTP_READ_TIMEOUT": "-1s"},
		"drain longer than timeout": {"SHUTDOWN_TIMEOUT": "5s", "SHUTDOWN_DRAIN_DELAY": "5s"},
		"bad log level":             {"LOG_LEVEL": "verbose"},
		"blank required value":      {"DATABASE_URL": "   "},
	}
	for name, overrides := range cases {
		t.Run(name, func(t *testing.T) {
			env := requiredEnv()
			for k, v := range overrides {
				env[k] = v
			}
			if _, err := Load(lookupFrom(env), ComponentWorker); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
