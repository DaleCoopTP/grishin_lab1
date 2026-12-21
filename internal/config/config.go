package config

import (
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr                string
	HTTPReadTimeout         time.Duration
	HTTPReadHeaderTimeout   time.Duration
	HTTPWriteTimeout        time.Duration
	HTTPIdleTimeout         time.Duration
	GRPCAddr                string
	LogLevel                slog.Level
	ShutdownTimeout         time.Duration
	DatabaseURL             string
	DatabaseMaxConns        int32
	DatabaseMinConns        int32
	DatabaseMaxConnLifetime time.Duration
	DatabaseConnectTimeout  time.Duration
	DatabaseQueryTimeout    time.Duration
	PositionCheckInterval   time.Duration
	PositionStaleAfter      time.Duration
	PositionWorkers         int
	PositionQueueSize       int
	PositionScanBatchSize   int
	PushGRPCAddr            string
	PushRequestTimeout      time.Duration
	PushAttemptTimeout      time.Duration
	BrokerBrokers           []string
	BrokerRequestTimeout    time.Duration
	TripEventsTopic         string
	TripCommandsTopic       string
	TripCommandsDLQTopic    string
	ConsumerGroup           string
	ConsumerWorkers         int
	ConsumerReconnectDelay  time.Duration

	PushRetryMaxAttempts        int
	PushBackoffInitial          time.Duration
	PushBackoffMax              time.Duration
	PushBackoffMultiplier       float64
	PushBackoffJitter           float64
	PushRateLimitRPS            float64
	PushRateLimitBurst          int
	PushBreakerFailureThreshold int
	PushBreakerOpenTimeout      time.Duration
	PushBreakerSuccessThreshold int
	OutboxPollInterval          time.Duration
	OutboxBatchSize             int

	WatchPositionsBuffer       int
	WatchPositionsDrainTimeout time.Duration
}

func Load() (Config, error) {
	r := &envReader{}
	cfg := Config{
		HTTPAddr:                r.required("HTTP_ADDR"),
		HTTPReadTimeout:         r.duration("HTTP_READ_TIMEOUT"),
		HTTPReadHeaderTimeout:   r.duration("HTTP_READ_HEADER_TIMEOUT"),
		HTTPWriteTimeout:        r.duration("HTTP_WRITE_TIMEOUT"),
		HTTPIdleTimeout:         r.duration("HTTP_IDLE_TIMEOUT"),
		GRPCAddr:                r.required("GRPC_ADDR"),
		LogLevel:                r.logLevel("LOG_LEVEL"),
		ShutdownTimeout:         r.duration("SHUTDOWN_TIMEOUT"),
		DatabaseURL:             r.required("DATABASE_URL"),
		DatabaseMaxConns:        r.int32Value("DATABASE_MAX_CONNS", false),
		DatabaseMinConns:        r.int32Value("DATABASE_MIN_CONNS", true),
		DatabaseMaxConnLifetime: r.duration("DATABASE_MAX_CONN_LIFETIME"),
		DatabaseConnectTimeout:  r.duration("DATABASE_CONNECT_TIMEOUT"),
		DatabaseQueryTimeout:    r.duration("DATABASE_QUERY_TIMEOUT"),
		PositionCheckInterval:   r.duration("POSITION_CHECK_INTERVAL"),
		PositionStaleAfter:      r.duration("POSITION_STALE_AFTER"),
		PositionWorkers:         r.positiveInt("POSITION_WORKERS"),
		PositionQueueSize:       r.positiveInt("POSITION_QUEUE_SIZE"),
		PositionScanBatchSize:   r.positiveInt("POSITION_SCAN_BATCH_SIZE"),
		PushGRPCAddr:            r.address("PUSH_GRPC_ADDR"),
		PushRequestTimeout:      r.duration("PUSH_REQUEST_TIMEOUT"),
		PushAttemptTimeout:      r.duration("PUSH_ATTEMPT_TIMEOUT"),
		BrokerBrokers:           r.brokerAddresses("BROKER_BROKERS"),
		BrokerRequestTimeout:    r.duration("BROKER_REQUEST_TIMEOUT"),
		TripEventsTopic:         r.required("TRIP_EVENTS_TOPIC"),
		TripCommandsTopic:       r.required("TRIP_COMMANDS_TOPIC"),
		TripCommandsDLQTopic:    r.required("TRIP_COMMANDS_DLQ_TOPIC"),
		ConsumerGroup:           r.required("CONSUMER_GROUP"),
		ConsumerWorkers:         r.positiveInt("CONSUMER_WORKERS"),
		ConsumerReconnectDelay:  r.duration("CONSUMER_RECONNECT_DELAY"),

		PushRetryMaxAttempts:        r.positiveInt("PUSH_RETRY_MAX_ATTEMPTS"),
		PushBackoffInitial:          r.duration("PUSH_BACKOFF_INITIAL"),
		PushBackoffMax:              r.duration("PUSH_BACKOFF_MAX"),
		PushBackoffMultiplier:       r.floatInRange("PUSH_BACKOFF_MULTIPLIER", 1, math.MaxFloat64),
		PushBackoffJitter:           r.floatInRange("PUSH_BACKOFF_JITTER", 0, 1),
		PushRateLimitRPS:            r.floatInRange("PUSH_RATE_LIMIT_RPS", 0, math.MaxFloat64),
		PushRateLimitBurst:          r.positiveInt("PUSH_RATE_LIMIT_BURST"),
		PushBreakerFailureThreshold: r.positiveInt("PUSH_BREAKER_FAILURE_THRESHOLD"),
		PushBreakerOpenTimeout:      r.duration("PUSH_BREAKER_OPEN_TIMEOUT"),
		PushBreakerSuccessThreshold: r.positiveInt("PUSH_BREAKER_SUCCESS_THRESHOLD"),
		OutboxPollInterval:          r.duration("OUTBOX_POLL_INTERVAL"),
		OutboxBatchSize:             r.positiveInt("OUTBOX_BATCH_SIZE"),

		WatchPositionsBuffer:       32,
		WatchPositionsDrainTimeout: time.Second,
	}
	if _, ok := os.LookupEnv("WATCH_POSITIONS_BUFFER"); ok {
		cfg.WatchPositionsBuffer = r.positiveInt("WATCH_POSITIONS_BUFFER")
	}
	if _, ok := os.LookupEnv("WATCH_POSITIONS_DRAIN_TIMEOUT"); ok {
		cfg.WatchPositionsDrainTimeout = r.duration("WATCH_POSITIONS_DRAIN_TIMEOUT")
	}
	if r.err != nil {
		return Config{}, r.err
	}
	if cfg.DatabaseMinConns > cfg.DatabaseMaxConns {
		return Config{}, fmt.Errorf("DATABASE_MIN_CONNS must not exceed DATABASE_MAX_CONNS")
	}
	if cfg.TripCommandsTopic == cfg.TripCommandsDLQTopic {
		return Config{}, fmt.Errorf("TRIP_COMMANDS_TOPIC and TRIP_COMMANDS_DLQ_TOPIC must be different")
	}
	if cfg.PushBackoffInitial > cfg.PushBackoffMax {
		return Config{}, fmt.Errorf("PUSH_BACKOFF_INITIAL must not exceed PUSH_BACKOFF_MAX")
	}
	return cfg, nil
}

type envReader struct {
	err error
}

func (r *envReader) required(name string) string {
	if r.err != nil {
		return ""
	}
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		r.err = fmt.Errorf("%s is required", name)
	}
	return value
}

func (r *envReader) duration(name string) time.Duration {
	value := r.required(name)
	if r.err != nil {
		return 0
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		r.err = fmt.Errorf("%s: %w", name, err)
		return 0
	}
	if parsed <= 0 {
		r.err = fmt.Errorf("%s must be positive", name)
	}
	return parsed
}

func (r *envReader) logLevel(name string) slog.Level {
	value := r.required(name)
	if r.err != nil {
		return 0
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(value)); err != nil {
		r.err = fmt.Errorf("%s: %w", name, err)
	}
	return level
}

func (r *envReader) int32Value(name string, allowZero bool) int32 {
	value := r.required(name)
	if r.err != nil {
		return 0
	}
	parsed, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		r.err = fmt.Errorf("%s: %w", name, err)
		return 0
	}
	if parsed < 0 || (!allowZero && parsed == 0) {
		if allowZero {
			r.err = fmt.Errorf("%s must be non-negative", name)
		} else {
			r.err = fmt.Errorf("%s must be positive", name)
		}
	}
	return int32(parsed)
}

func (r *envReader) positiveInt(name string) int {
	value := r.required(name)
	if r.err != nil {
		return 0
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		r.err = fmt.Errorf("%s: %w", name, err)
		return 0
	}
	if parsed <= 0 {
		r.err = fmt.Errorf("%s must be positive", name)
	}
	return parsed
}

// floatInRange reads a finite value in (min, max].
func (r *envReader) floatInRange(name string, min, max float64) float64 {
	value := r.required(name)
	if r.err != nil {
		return 0
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		r.err = fmt.Errorf("%s: %w", name, err)
		return 0
	}
	if !(parsed > min && parsed <= max) {
		r.err = fmt.Errorf("%s must be greater than %g and at most %g", name, min, max)
		return 0
	}
	return parsed
}

func (r *envReader) address(name string) string {
	value := r.required(name)
	if r.err == nil && !validAddress(value) {
		r.err = fmt.Errorf("%s must be a host and port", name)
	}
	return value
}

func (r *envReader) brokerAddresses(name string) []string {
	value := r.required(name)
	if r.err != nil {
		return nil
	}
	addresses := strings.Split(value, ",")
	for i, address := range addresses {
		address = strings.TrimSpace(address)
		if !validAddress(address) {
			r.err = fmt.Errorf("%s must contain comma-separated host:port addresses", name)
			return nil
		}
		addresses[i] = address
	}
	return addresses
}

func validAddress(value string) bool {
	host, port, splitErr := net.SplitHostPort(value)
	number, portErr := strconv.ParseUint(port, 10, 16)
	return splitErr == nil && host != "" && !strings.ContainsAny(host, "/?#@ \t\r\n") && portErr == nil && number != 0
}
