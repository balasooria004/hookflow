// Package config loads and validates process configuration from environment
// variables. Configuration is read once at startup and passed explicitly to the
// components that need it; there is no global configuration state.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

// Environment names the deployment environment.
type Environment string

const (
	EnvDevelopment Environment = "development"
	EnvTest        Environment = "test"
	EnvProduction  Environment = "production"
)

// Component selects which process is loading configuration, because the
// processes require different secrets.
type Component int

const (
	ComponentAPI Component = iota + 1
	ComponentWorker
)

// devOnlyMarker appears in the placeholder secrets of .env.example. Production
// refuses to start with them.
const devOnlyMarker = "dev-only"

// Config is the complete configuration shared by HookFlow processes.
type Config struct {
	Environment Environment
	Log         LogConfig
	HTTP        HTTPConfig
	Postgres    PostgresConfig
	Redis       RedisConfig
	Worker      WorkerConfig
	Auth        AuthConfig
	Security    SecurityConfig
	Events      EventsConfig
}

// AuthConfig controls user authentication.
type AuthConfig struct {
	JWTSecret  []byte
	JWTIssuer  string
	TokenTTL   time.Duration
	BcryptCost int
	RateLimit  AuthRateLimit
}

// AuthRateLimit throttles authentication endpoints (brute force, abuse).
type AuthRateLimit struct {
	Enabled bool
	// LoginPerIP login attempts per client IP per LoginWindow.
	LoginPerIP  int
	LoginWindow time.Duration
	// RegisterPerIP registrations per client IP per RegisterWindow.
	RegisterPerIP  int
	RegisterWindow time.Duration
	// FailedLoginsPerEmail failed logins for one account per FailedLoginWindow
	// before further attempts are refused (stops distributed guessing).
	FailedLoginsPerEmail int
	FailedLoginWindow    time.Duration
}

// SecurityConfig controls secret encryption and outbound-request (SSRF) policy.
type SecurityConfig struct {
	// EncryptionKey is the 32-byte AES-256 key for endpoint signing secrets.
	EncryptionKey []byte
	// AllowInsecureHTTP permits http:// endpoint URLs (local development only).
	AllowInsecureHTTP bool
	// AllowedDestinationCIDRs are private ranges explicitly allowed as webhook
	// destinations (e.g. the Docker network for the local demo). Empty in production.
	AllowedDestinationCIDRs []netip.Prefix
	// MetricsToken, if set, is required as a bearer token on /metrics.
	MetricsToken string
	// TrustedProxyCIDRs are load balancers whose X-Forwarded-For is trusted
	// for the client IP (rate limits, audit). Empty: use the TCP peer.
	TrustedProxyCIDRs []netip.Prefix
}

// EventsConfig controls event ingestion.
type EventsConfig struct {
	MaxPayloadBytes int64
}

// LogConfig controls structured logging.
type LogConfig struct {
	Level  slog.Level
	Format string // "json" or "text"
}

// HTTPConfig controls the API HTTP server.
type HTTPConfig struct {
	Addr              string
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ShutdownTimeout   time.Duration
	// ShutdownDrainDelay is how long /ready reports "draining" before the
	// server stops accepting connections, so load balancers can stop routing.
	ShutdownDrainDelay time.Duration
	ReadinessTimeout   time.Duration
}

// PostgresConfig controls the PostgreSQL connection pool.
type PostgresConfig struct {
	URL                    string
	MaxConns               int32
	MinConns               int32
	MaxConnLifetime        time.Duration
	MaxConnIdleTime        time.Duration
	ConnectTimeout         time.Duration
	StatementTimeout       time.Duration
	IdleInTxSessionTimeout time.Duration
}

// RedisConfig controls the Redis client.
type RedisConfig struct {
	URL          string
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolSize     int
}

// WorkerConfig controls the background worker process.
type WorkerConfig struct {
	// ID identifies this worker instance in leases and attempt records.
	ID string
	// OpsAddr serves /health, /ready and /metrics for the worker process.
	OpsAddr string
	// Concurrency is the number of deliveries processed in parallel.
	Concurrency int
	// DeliveryTimeout bounds one HTTP delivery attempt end to end.
	DeliveryTimeout time.Duration
	// LeaseDuration is how long a claimed delivery belongs to this worker.
	// It must comfortably exceed DeliveryTimeout.
	LeaseDuration time.Duration
	// RelayPollInterval is how often the outbox relay looks for due deliveries when idle.
	RelayPollInterval time.Duration
	// RelayBatchSize is the maximum number of deliveries dispatched per relay pass.
	RelayBatchSize int
	// RedispatchAfter is how long a dispatched but unclaimed delivery waits
	// before the relay publishes it again (covers lost stream messages).
	RedispatchAfter time.Duration
	StreamName      string
	StreamGroup     string
	// StreamMaxLen approximately caps the Redis stream length.
	StreamMaxLen int64
	// ReaperInterval is how often expired leases (crashed workers) are
	// reclaimed and pending stream messages of dead consumers are recovered.
	ReaperInterval time.Duration
	// ReclaimMinIdle is how long a stream message may stay unacknowledged
	// before another consumer takes it over (XAUTOCLAIM).
	ReclaimMinIdle time.Duration
	// ReplayPollInterval is how often the worker looks for replay batches.
	ReplayPollInterval time.Duration
	// RetentionInterval is how often old data is deleted.
	RetentionInterval  time.Duration
	AuditRetentionDays int
	StatsRetentionDays int
	// QueueSampleInterval is how often queue-depth gauges are refreshed.
	QueueSampleInterval time.Duration
}

// FromEnv loads configuration from the process environment.
func FromEnv(c Component) (Config, error) {
	return Load(os.LookupEnv, c)
}

// Load loads configuration using the given lookup function (os.LookupEnv in
// production, a map in tests). All problems are reported together.
func Load(lookup func(string) (string, bool), component Component) (Config, error) {
	l := &loader{lookup: lookup}

	cfg := Config{
		Environment: Environment(l.str("ENVIRONMENT", string(EnvDevelopment))),
		Log: LogConfig{
			Level:  l.logLevel("LOG_LEVEL", slog.LevelInfo),
			Format: l.str("LOG_FORMAT", "json"),
		},
		HTTP: HTTPConfig{
			Addr:               l.str("HTTP_ADDR", ":8080"),
			ReadHeaderTimeout:  l.duration("HTTP_READ_HEADER_TIMEOUT", 5*time.Second),
			ReadTimeout:        l.duration("HTTP_READ_TIMEOUT", 15*time.Second),
			WriteTimeout:       l.duration("HTTP_WRITE_TIMEOUT", 30*time.Second),
			IdleTimeout:        l.duration("HTTP_IDLE_TIMEOUT", 60*time.Second),
			ShutdownTimeout:    l.duration("SHUTDOWN_TIMEOUT", 30*time.Second),
			ShutdownDrainDelay: l.duration("SHUTDOWN_DRAIN_DELAY", 0),
			ReadinessTimeout:   l.duration("READINESS_TIMEOUT", 2*time.Second),
		},
		Postgres: PostgresConfig{
			URL:                    l.requiredStr("DATABASE_URL"),
			MaxConns:               int32(l.int("DB_MAX_CONNS", 20)),
			MinConns:               int32(l.int("DB_MIN_CONNS", 2)),
			MaxConnLifetime:        l.duration("DB_MAX_CONN_LIFETIME", time.Hour),
			MaxConnIdleTime:        l.duration("DB_MAX_CONN_IDLE_TIME", 10*time.Minute),
			ConnectTimeout:         l.duration("DB_CONNECT_TIMEOUT", 30*time.Second),
			StatementTimeout:       l.duration("DB_STATEMENT_TIMEOUT", 30*time.Second),
			IdleInTxSessionTimeout: l.duration("DB_IDLE_IN_TX_SESSION_TIMEOUT", 60*time.Second),
		},
		Redis: RedisConfig{
			URL:          l.requiredStr("REDIS_URL"),
			DialTimeout:  l.duration("REDIS_DIAL_TIMEOUT", 5*time.Second),
			ReadTimeout:  l.duration("REDIS_READ_TIMEOUT", 3*time.Second),
			WriteTimeout: l.duration("REDIS_WRITE_TIMEOUT", 3*time.Second),
			PoolSize:     l.int("REDIS_POOL_SIZE", 20),
		},
		Worker: WorkerConfig{
			ID:                  l.str("WORKER_ID", defaultWorkerID()),
			OpsAddr:             l.str("WORKER_OPS_ADDR", ":9091"),
			Concurrency:         l.int("WORKER_CONCURRENCY", 20),
			DeliveryTimeout:     l.duration("DELIVERY_TIMEOUT", 10*time.Second),
			LeaseDuration:       l.duration("LEASE_DURATION", 60*time.Second),
			RelayPollInterval:   l.duration("RELAY_POLL_INTERVAL", 500*time.Millisecond),
			RelayBatchSize:      l.int("RELAY_BATCH_SIZE", 200),
			RedispatchAfter:     l.duration("REDISPATCH_AFTER", 30*time.Second),
			StreamName:          l.str("STREAM_NAME", "hookflow:deliveries"),
			StreamGroup:         l.str("STREAM_GROUP", "hookflow-workers"),
			StreamMaxLen:        int64(l.int("STREAM_MAX_LEN", 100000)),
			ReaperInterval:      l.duration("REAPER_INTERVAL", 15*time.Second),
			ReclaimMinIdle:      l.duration("RECLAIM_MIN_IDLE", 90*time.Second),
			ReplayPollInterval:  l.duration("REPLAY_POLL_INTERVAL", 2*time.Second),
			RetentionInterval:   l.duration("RETENTION_INTERVAL", time.Hour),
			AuditRetentionDays:  l.int("AUDIT_RETENTION_DAYS", 365),
			StatsRetentionDays:  l.int("STATS_RETENTION_DAYS", 400),
			QueueSampleInterval: l.duration("QUEUE_SAMPLE_INTERVAL", 15*time.Second),
		},
		Auth: AuthConfig{
			JWTIssuer:  l.str("JWT_ISSUER", "hookflow"),
			TokenTTL:   l.duration("JWT_TTL", time.Hour),
			BcryptCost: l.int("BCRYPT_COST", 12),
			RateLimit: AuthRateLimit{
				Enabled:              l.bool("AUTH_RATE_LIMIT_ENABLED", true),
				LoginPerIP:           l.int("LOGIN_RATE_LIMIT", 20),
				LoginWindow:          l.duration("LOGIN_RATE_WINDOW", 5*time.Minute),
				RegisterPerIP:        l.int("REGISTER_RATE_LIMIT", 10),
				RegisterWindow:       l.duration("REGISTER_RATE_WINDOW", time.Hour),
				FailedLoginsPerEmail: l.int("LOGIN_FAILURE_LIMIT", 10),
				FailedLoginWindow:    l.duration("LOGIN_FAILURE_WINDOW", 15*time.Minute),
			},
		},
		Security: SecurityConfig{
			AllowInsecureHTTP:       l.bool("ALLOW_INSECURE_HTTP", false),
			AllowedDestinationCIDRs: l.cidrs("SSRF_ALLOWED_CIDRS"),
			MetricsToken:            l.str("METRICS_TOKEN", ""),
			TrustedProxyCIDRs:       l.cidrs("TRUSTED_PROXY_CIDRS"),
		},
		Events: EventsConfig{
			MaxPayloadBytes: int64(l.int("MAX_EVENT_PAYLOAD_BYTES", 256*1024)),
		},
	}

	// Both processes need the encryption key: the API encrypts signing
	// secrets, the worker decrypts them to sign deliveries.
	cfg.Security.EncryptionKey = l.base64Key("ENCRYPTION_KEY", 32)
	switch component {
	case ComponentAPI:
		cfg.Auth.JWTSecret = []byte(l.requiredStr("JWT_SECRET"))
		cfg.validateAPI(l)
	case ComponentWorker:
		cfg.validateWorker(l)
	}

	cfg.validate(l)
	if err := errors.Join(l.errs...); err != nil {
		return Config{}, fmt.Errorf("invalid configuration: %w", err)
	}
	return cfg, nil
}

func (c *Config) validate(l *loader) {
	switch c.Environment {
	case EnvDevelopment, EnvTest, EnvProduction:
	default:
		l.fail("ENVIRONMENT", "must be one of development, test, production")
	}
	if c.Log.Format != "json" && c.Log.Format != "text" {
		l.fail("LOG_FORMAT", "must be json or text")
	}
	if c.Postgres.MaxConns < 1 {
		l.fail("DB_MAX_CONNS", "must be >= 1")
	}
	if c.Postgres.MinConns < 0 || c.Postgres.MinConns > c.Postgres.MaxConns {
		l.fail("DB_MIN_CONNS", "must be between 0 and DB_MAX_CONNS")
	}
	if c.Redis.PoolSize < 1 {
		l.fail("REDIS_POOL_SIZE", "must be >= 1")
	}
	if strings.TrimSpace(c.Worker.ID) == "" {
		l.fail("WORKER_ID", "must not be empty")
	}
	positive := map[string]time.Duration{
		"HTTP_READ_HEADER_TIMEOUT":      c.HTTP.ReadHeaderTimeout,
		"HTTP_READ_TIMEOUT":             c.HTTP.ReadTimeout,
		"HTTP_WRITE_TIMEOUT":            c.HTTP.WriteTimeout,
		"HTTP_IDLE_TIMEOUT":             c.HTTP.IdleTimeout,
		"SHUTDOWN_TIMEOUT":              c.HTTP.ShutdownTimeout,
		"READINESS_TIMEOUT":             c.HTTP.ReadinessTimeout,
		"DB_CONNECT_TIMEOUT":            c.Postgres.ConnectTimeout,
		"DB_STATEMENT_TIMEOUT":          c.Postgres.StatementTimeout,
		"DB_IDLE_IN_TX_SESSION_TIMEOUT": c.Postgres.IdleInTxSessionTimeout,
		"REDIS_DIAL_TIMEOUT":            c.Redis.DialTimeout,
		"REDIS_READ_TIMEOUT":            c.Redis.ReadTimeout,
		"REDIS_WRITE_TIMEOUT":           c.Redis.WriteTimeout,
	}
	for key, d := range positive {
		if d <= 0 {
			l.fail(key, "must be a positive duration")
		}
	}
	if c.HTTP.ShutdownDrainDelay < 0 || c.HTTP.ShutdownDrainDelay >= c.HTTP.ShutdownTimeout {
		l.fail("SHUTDOWN_DRAIN_DELAY", "must be >= 0 and less than SHUTDOWN_TIMEOUT")
	}
	if c.Security.MetricsToken != "" && len(c.Security.MetricsToken) < 16 {
		l.fail("METRICS_TOKEN", "must be at least 16 characters")
	}
	if c.Environment == EnvProduction {
		if c.Security.MetricsToken == "" {
			l.fail("METRICS_TOKEN", "is required in production (protects /metrics)")
		}
		if strings.Contains(string(c.Security.EncryptionKey), devOnlyMarker) {
			l.fail("ENCRYPTION_KEY", "the .env.example placeholder must not be used in production")
		}
		if c.Security.AllowInsecureHTTP {
			l.fail("ALLOW_INSECURE_HTTP", "must not be enabled in production")
		}
	}
}

func (c *Config) validateWorker(l *loader) {
	w := c.Worker
	if w.Concurrency < 1 || w.Concurrency > 1000 {
		l.fail("WORKER_CONCURRENCY", "must be between 1 and 1000")
	}
	if w.DeliveryTimeout < 100*time.Millisecond || w.DeliveryTimeout > 5*time.Minute {
		l.fail("DELIVERY_TIMEOUT", "must be between 100ms and 5m")
	}
	// The lease must outlive the HTTP call plus the time to record its
	// result; otherwise a healthy worker could lose its lease mid-delivery.
	if w.LeaseDuration < w.DeliveryTimeout+10*time.Second {
		l.fail("LEASE_DURATION", "must be at least DELIVERY_TIMEOUT + 10s")
	}
	if w.RelayPollInterval < 10*time.Millisecond || w.RelayPollInterval > time.Minute {
		l.fail("RELAY_POLL_INTERVAL", "must be between 10ms and 1m")
	}
	if w.RelayBatchSize < 1 || w.RelayBatchSize > 5000 {
		l.fail("RELAY_BATCH_SIZE", "must be between 1 and 5000")
	}
	if w.RedispatchAfter < time.Second {
		l.fail("REDISPATCH_AFTER", "must be at least 1s")
	}
	if strings.TrimSpace(w.StreamName) == "" {
		l.fail("STREAM_NAME", "must not be empty")
	}
	if strings.TrimSpace(w.StreamGroup) == "" {
		l.fail("STREAM_GROUP", "must not be empty")
	}
	if w.StreamMaxLen < 1000 {
		l.fail("STREAM_MAX_LEN", "must be at least 1000")
	}
	if w.ReaperInterval < 100*time.Millisecond || w.ReaperInterval > 10*time.Minute {
		l.fail("REAPER_INTERVAL", "must be between 100ms and 10m")
	}
	// A message idle for less than a lease could still be in progress.
	if w.ReclaimMinIdle < w.LeaseDuration {
		l.fail("RECLAIM_MIN_IDLE", "must be at least LEASE_DURATION")
	}
	if w.ReplayPollInterval < 100*time.Millisecond || w.ReplayPollInterval > 10*time.Minute {
		l.fail("REPLAY_POLL_INTERVAL", "must be between 100ms and 10m")
	}
	if w.RetentionInterval < time.Second || w.RetentionInterval > 24*time.Hour {
		l.fail("RETENTION_INTERVAL", "must be between 1s and 24h")
	}
	if w.AuditRetentionDays < 1 || w.AuditRetentionDays > 3650 {
		l.fail("AUDIT_RETENTION_DAYS", "must be between 1 and 3650")
	}
	if w.StatsRetentionDays < 1 || w.StatsRetentionDays > 3650 {
		l.fail("STATS_RETENTION_DAYS", "must be between 1 and 3650")
	}
	if w.QueueSampleInterval < time.Second || w.QueueSampleInterval > 5*time.Minute {
		l.fail("QUEUE_SAMPLE_INTERVAL", "must be between 1s and 5m")
	}
}

func (c *Config) validateAPI(l *loader) {
	if len(c.Auth.JWTSecret) > 0 && len(c.Auth.JWTSecret) < 32 {
		l.fail("JWT_SECRET", "must be at least 32 bytes")
	}
	if c.Auth.TokenTTL < time.Minute || c.Auth.TokenTTL > 24*time.Hour {
		l.fail("JWT_TTL", "must be between 1m and 24h")
	}
	if c.Auth.BcryptCost < 4 || c.Auth.BcryptCost > 31 {
		l.fail("BCRYPT_COST", "must be between 4 and 31")
	}
	if rl := c.Auth.RateLimit; rl.Enabled {
		if rl.LoginPerIP < 1 || rl.RegisterPerIP < 1 || rl.FailedLoginsPerEmail < 1 {
			l.fail("LOGIN_RATE_LIMIT", "auth rate limits must be at least 1 (or set AUTH_RATE_LIMIT_ENABLED=false)")
		}
		if rl.LoginWindow <= 0 || rl.RegisterWindow <= 0 || rl.FailedLoginWindow <= 0 {
			l.fail("LOGIN_RATE_WINDOW", "auth rate-limit windows must be positive durations")
		}
	}
	if c.Events.MaxPayloadBytes < 1024 || c.Events.MaxPayloadBytes > 10*1024*1024 {
		l.fail("MAX_EVENT_PAYLOAD_BYTES", "must be between 1024 and 10485760")
	}
	if c.Environment == EnvProduction {
		if strings.Contains(string(c.Auth.JWTSecret), devOnlyMarker) {
			l.fail("JWT_SECRET", "the .env.example placeholder must not be used in production")
		}
		if c.Auth.BcryptCost < 10 {
			l.fail("BCRYPT_COST", "must be at least 10 in production")
		}
	}
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

// loader reads typed values and accumulates errors instead of failing on the first one.
type loader struct {
	lookup func(string) (string, bool)
	errs   []error
}

func (l *loader) fail(key, msg string) {
	l.errs = append(l.errs, fmt.Errorf("%s: %s", key, msg))
}

func (l *loader) raw(key string) (string, bool) {
	v, ok := l.lookup(key)
	if !ok {
		return "", false
	}
	v = strings.TrimSpace(v)
	return v, v != ""
}

func (l *loader) str(key, def string) string {
	if v, ok := l.raw(key); ok {
		return v
	}
	return def
}

func (l *loader) requiredStr(key string) string {
	v, ok := l.raw(key)
	if !ok {
		l.fail(key, "is required")
	}
	return v
}

func (l *loader) int(key string, def int) int {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.fail(key, "must be an integer")
		return def
	}
	return n
}

func (l *loader) duration(key string, def time.Duration) time.Duration {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		l.fail(key, "must be a duration such as 500ms, 10s or 5m")
		return def
	}
	return d
}

func (l *loader) bool(key string, def bool) bool {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail(key, "must be true or false")
		return def
	}
	return b
}

// base64Key reads a required base64-encoded key of exactly n bytes.
func (l *loader) base64Key(key string, n int) []byte {
	v, ok := l.raw(key)
	if !ok {
		l.fail(key, "is required")
		return nil
	}
	b, err := base64.StdEncoding.DecodeString(v)
	if err != nil || len(b) != n {
		l.fail(key, fmt.Sprintf("must be %d random bytes, base64-encoded (e.g. openssl rand -base64 %d)", n, n))
		return nil
	}
	return b
}

// cidrs reads a comma-separated list of CIDR prefixes.
func (l *loader) cidrs(key string) []netip.Prefix {
	v, ok := l.raw(key)
	if !ok {
		return nil
	}
	var out []netip.Prefix
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		p, err := netip.ParsePrefix(part)
		if err != nil {
			l.fail(key, fmt.Sprintf("%q is not a valid CIDR prefix", part))
			continue
		}
		out = append(out, p.Masked())
	}
	return out
}

func (l *loader) logLevel(key string, def slog.Level) slog.Level {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(v)); err != nil {
		l.fail(key, "must be debug, info, warn or error")
		return def
	}
	return lvl
}
