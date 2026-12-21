package config_test

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/DaleCoopTP/grishin_lab1/internal/config"
)

const (
	envPushBreakerFailures   = "PUSH_BREAKER_FAILURE_THRESHOLD"
	envPushBreakerTimeout    = "PUSH_BREAKER_OPEN_TIMEOUT"
	envPushBreakerSuccesses  = "PUSH_BREAKER_SUCCESS_THRESHOLD"
	envPushAttemptTimeout    = "PUSH_ATTEMPT_TIMEOUT"
	envPushRetryMaxAttempts  = "PUSH_RETRY_MAX_ATTEMPTS"
	envPushBackoffInitial    = "PUSH_BACKOFF_INITIAL"
	envPushBackoffMax        = "PUSH_BACKOFF_MAX"
	envPushBackoffMultiplier = "PUSH_BACKOFF_MULTIPLIER"
	envPushBackoffJitter     = "PUSH_BACKOFF_JITTER"
	envPushRateLimitRPS      = "PUSH_RATE_LIMIT_RPS"
	envPushRateLimitBurst    = "PUSH_RATE_LIMIT_BURST"
	envOutboxPollInterval    = "OUTBOX_POLL_INTERVAL"
	envOutboxBatchSize       = "OUTBOX_BATCH_SIZE"
	envGRPCAddr              = "GRPC_ADDR"
	envCheckInterval         = "POSITION_CHECK_INTERVAL"
	envStaleAfter            = "POSITION_STALE_AFTER"
	envWorkers               = "POSITION_WORKERS"
	envQueueSize             = "POSITION_QUEUE_SIZE"
	envBatchSize             = "POSITION_SCAN_BATCH_SIZE"
	envPushAddr              = "PUSH_GRPC_ADDR"
	pushAddr                 = "127.0.0.1:9095"
	envPushTimeout           = "PUSH_REQUEST_TIMEOUT"
	envBrokerBrokers         = "BROKER_BROKERS"
	envBrokerTimeout         = "BROKER_REQUEST_TIMEOUT"
	envEventsTopic           = "TRIP_EVENTS_TOPIC"
	eventsTopic              = "trip.events.v1"
	envCommandsTopic         = "TRIP_COMMANDS_TOPIC"
	commandTopic             = "trip.commands.v1"
	envDLQTopic              = "TRIP_COMMANDS_DLQ_TOPIC"
	dlqTopic                 = "trip.commands.v1.dlq"
	envConsumerGroup         = "CONSUMER_GROUP"
	envConsumerWorkers       = "CONSUMER_WORKERS"
	envReconnectDelay        = "CONSUMER_RECONNECT_DELAY"
	envWatchBuffer           = "WATCH_POSITIONS_BUFFER"
	envWatchDrain            = "WATCH_POSITIONS_DRAIN_TIMEOUT"
)

func validEnv() map[string]string {
	return map[string]string{
		envPushBreakerFailures:       "5",
		envPushBreakerTimeout:        "10s",
		envPushBreakerSuccesses:      "2",
		"HTTP_ADDR":                  ":8080",
		"HTTP_READ_TIMEOUT":          "15s",
		"HTTP_READ_HEADER_TIMEOUT":   "5s",
		"HTTP_WRITE_TIMEOUT":         "15s",
		"HTTP_IDLE_TIMEOUT":          "60s",
		envGRPCAddr:                  "127.0.0.1:9091",
		"LOG_LEVEL":                  "info",
		"SHUTDOWN_TIMEOUT":           "10s",
		"DATABASE_URL":               "postgres://localhost:5432/tripgo?sslmode=disable",
		"DATABASE_MAX_CONNS":         "10",
		"DATABASE_MIN_CONNS":         "2",
		"DATABASE_MAX_CONN_LIFETIME": "30m",
		"DATABASE_CONNECT_TIMEOUT":   "5s",
		"DATABASE_QUERY_TIMEOUT":     "3s",
		envCheckInterval:             "30s",
		envStaleAfter:                "60s",
		envWorkers:                   "4",
		envQueueSize:                 "100",
		envBatchSize:                 "100",
		envPushAddr:                  pushAddr,
		envPushAttemptTimeout:        "500ms",
		envPushTimeout:               "1s",
		envBrokerBrokers:             "localhost:19092, [::1]:29092",
		envBrokerTimeout:             "3s",
		envEventsTopic:               eventsTopic,
		envCommandsTopic:             commandTopic,
		envDLQTopic:                  dlqTopic,
		envConsumerGroup:             "trip-service",
		envConsumerWorkers:           "3",
		envReconnectDelay:            "1s",
		envWatchBuffer:               "64",
		envWatchDrain:                "2s",
		envPushRetryMaxAttempts:      "3",
		envPushBackoffInitial:        "100ms",
		envPushBackoffMax:            "2s",
		envPushBackoffMultiplier:     "2.0",
		envPushBackoffJitter:         "0.2",
		envPushRateLimitRPS:          "20",
		envPushRateLimitBurst:        "40",
		envOutboxPollInterval:        "1s",
		envOutboxBatchSize:           "100",
	}
}

func setEnv(t *testing.T, env map[string]string) {
	t.Helper()
	for name, value := range env {
		t.Setenv(name, value)
	}
}

func TestLoadReadsServiceSettings(t *testing.T) {
	setEnv(t, validEnv())

	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GRPCAddr != "127.0.0.1:9091" {
		t.Fatalf("gRPC address: got %q", cfg.GRPCAddr)
	}
	if cfg.PositionCheckInterval != 30*time.Second || cfg.PositionStaleAfter != time.Minute {
		t.Fatalf("intervals: got %s and %s", cfg.PositionCheckInterval, cfg.PositionStaleAfter)
	}
	if cfg.PositionWorkers != 4 || cfg.PositionQueueSize != 100 || cfg.PositionScanBatchSize != 100 {
		t.Fatalf("pool: got %d workers and queue %d", cfg.PositionWorkers, cfg.PositionQueueSize)
	}
	if cfg.PushGRPCAddr != pushAddr || cfg.PushRequestTimeout != time.Second || cfg.PushAttemptTimeout != 500*time.Millisecond {
		t.Fatalf("push: got %q, task timeout %s, attempt timeout %s", cfg.PushGRPCAddr, cfg.PushRequestTimeout, cfg.PushAttemptTimeout)
	}
	if !slices.Equal(cfg.BrokerBrokers, []string{"localhost:19092", "[::1]:29092"}) ||
		cfg.BrokerRequestTimeout != 3*time.Second || cfg.TripEventsTopic != eventsTopic {
		t.Fatalf("broker: got %v, %s and %q", cfg.BrokerBrokers, cfg.BrokerRequestTimeout, cfg.TripEventsTopic)
	}
	if cfg.TripCommandsTopic != commandTopic || cfg.TripCommandsDLQTopic != dlqTopic ||
		cfg.ConsumerGroup != "trip-service" || cfg.ConsumerWorkers != 3 || cfg.ConsumerReconnectDelay != time.Second {
		t.Fatalf("unexpected Kafka consumer settings: %+v", cfg)
	}
	if cfg.WatchPositionsBuffer != 64 || cfg.WatchPositionsDrainTimeout != 2*time.Second {
		t.Fatalf("unexpected position subscription settings: buffer %d, drain timeout %v", cfg.WatchPositionsBuffer, cfg.WatchPositionsDrainTimeout)
	}
}

func TestLoadDefaultsPositionSubscriptionSettings(t *testing.T) {
	setEnv(t, validEnv())
	for _, name := range []string{envWatchBuffer, envWatchDrain} {
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WatchPositionsBuffer != 32 || cfg.WatchPositionsDrainTimeout != time.Second {
		t.Fatalf("unexpected position subscription defaults: buffer %d, drain timeout %v", cfg.WatchPositionsBuffer, cfg.WatchPositionsDrainTimeout)
	}
}

func TestLoadRejectsInvalidServiceSettings(t *testing.T) {
	tests := []struct {
		name  string
		env   string
		value string
		want  string
	}{
		{name: "missing gRPC address", env: envGRPCAddr, value: "", want: "GRPC_ADDR is required"},
		{name: "missing interval", env: envCheckInterval, value: "", want: "POSITION_CHECK_INTERVAL is required"},
		{name: "zero interval", env: envCheckInterval, value: "0s", want: "POSITION_CHECK_INTERVAL must be positive"},
		{name: "malformed stale period", env: envStaleAfter, value: "minute", want: "POSITION_STALE_AFTER"},
		{name: "missing workers", env: envWorkers, value: "", want: "POSITION_WORKERS is required"},
		{name: "zero workers", env: envWorkers, value: "0", want: "POSITION_WORKERS must be positive"},
		{name: "fractional workers", env: envWorkers, value: "1.5", want: "POSITION_WORKERS"},
		{name: "negative queue", env: envQueueSize, value: "-1", want: "POSITION_QUEUE_SIZE must be positive"},
		{name: "zero batch", env: envBatchSize, value: "0", want: "POSITION_SCAN_BATCH_SIZE must be positive"},
		{name: "missing push address", env: envPushAddr, value: "", want: "PUSH_GRPC_ADDR is required"},
		{name: "push address with scheme", env: envPushAddr, value: "http://localhost:9095", want: envPushAddr},
		{name: "push address without host", env: envPushAddr, value: ":9095", want: envPushAddr},
		{name: "push address without port", env: envPushAddr, value: "localhost", want: envPushAddr},
		{name: "push address with invalid port", env: envPushAddr, value: "localhost:65536", want: envPushAddr},
		{name: "negative push timeout", env: envPushTimeout, value: "-1s", want: "PUSH_REQUEST_TIMEOUT must be positive"},
		{name: "missing brokers", env: envBrokerBrokers, value: "", want: "BROKER_BROKERS is required"},
		{name: "malformed broker", env: envBrokerBrokers, value: "localhost:19092,broker", want: envBrokerBrokers},
		{name: "empty broker", env: envBrokerBrokers, value: "localhost:19092,", want: envBrokerBrokers},
		{name: "zero broker timeout", env: envBrokerTimeout, value: "0s", want: "BROKER_REQUEST_TIMEOUT must be positive"},
		{name: "missing events topic", env: envEventsTopic, value: "", want: "TRIP_EVENTS_TOPIC is required"},
		{name: "missing commands topic", env: envCommandsTopic, value: "", want: envCommandsTopic},
		{name: "DLQ loop", env: envDLQTopic, value: commandTopic, want: "must be different"},
		{name: "missing group", env: envConsumerGroup, value: "", want: envConsumerGroup},
		{name: "zero consumer workers", env: envConsumerWorkers, value: "0", want: envConsumerWorkers},
		{name: "zero reconnect delay", env: envReconnectDelay, value: "0s", want: envReconnectDelay},
		{name: "zero position stream buffer", env: envWatchBuffer, value: "0", want: envWatchBuffer},
		{name: "zero position stream drain timeout", env: envWatchDrain, value: "0s", want: envWatchDrain},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := validEnv()
			env[tt.env] = tt.value
			setEnv(t, env)

			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got error %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestLoadResilienceSettings(t *testing.T) {
	setEnv(t, validEnv())
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PushRetryMaxAttempts != 3 || cfg.PushBackoffInitial != 100*time.Millisecond ||
		cfg.PushBackoffMax != 2*time.Second || cfg.PushBackoffMultiplier != 2 || cfg.PushBackoffJitter != 0.2 {
		t.Fatalf("unexpected retry settings: %+v", cfg)
	}
	if cfg.PushRateLimitRPS != 20 || cfg.PushRateLimitBurst != 40 {
		t.Fatalf("unexpected rate limit: %g RPS, burst %d", cfg.PushRateLimitRPS, cfg.PushRateLimitBurst)
	}
	if cfg.PushBreakerFailureThreshold != 5 || cfg.PushBreakerOpenTimeout != 10*time.Second ||
		cfg.PushBreakerSuccessThreshold != 2 {
		t.Fatalf("unexpected circuit breaker settings: %+v", cfg)
	}
	if cfg.OutboxPollInterval != time.Second || cfg.OutboxBatchSize != 100 {
		t.Fatalf("unexpected outbox settings: %s, batch %d", cfg.OutboxPollInterval, cfg.OutboxBatchSize)
	}
}

func TestLoadRejectsInvalidResilienceSettings(t *testing.T) {
	tests := []struct{ env, value string }{
		{envPushRetryMaxAttempts, ""},
		{envPushRetryMaxAttempts, "0"},
		{envPushBackoffInitial, "0s"},
		{envPushBackoffInitial, "3s"},
		{envPushBackoffMax, "-1s"},
		{envPushBackoffMultiplier, "1"},
		{envPushBackoffMultiplier, "+Inf"},
		{envPushBackoffJitter, "NaN"},
		{envPushBackoffJitter, "0"},
		{envPushBackoffJitter, "1.01"},
		{envPushRateLimitRPS, "0"},
		{envPushRateLimitRPS, "NaN"},
		{envPushRateLimitBurst, "-1"},
		{envPushAttemptTimeout, "0s"},
		{envOutboxPollInterval, "0s"},
		{envOutboxBatchSize, "0"},
		{envPushBreakerFailures, "0"},
		{envPushBreakerTimeout, "0s"},
		{envPushBreakerSuccesses, "-1"},
	}
	for _, tt := range tests {
		t.Run(tt.env+"="+tt.value, func(t *testing.T) {
			setEnv(t, validEnv())
			t.Setenv(tt.env, tt.value)
			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), tt.env) {
				t.Fatalf("got error %v, want it to contain %q", err, tt.env)
			}
		})
	}
}
