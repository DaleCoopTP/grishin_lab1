package retry

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// HTTPStatus classifies HTTP responses. The caller handles transport errors.
func HTTPStatus(statusCode int, retryAfter string, now time.Time) Decision {
	if statusCode == http.StatusTooManyRequests {
		return Decision{Retry: true, RetryAfter: parseRetryAfter(retryAfter, now)}
	}
	return Decision{Retry: statusCode >= 500 && statusCode <= 599}
}

func parseRetryAfter(value string, now time.Time) *time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		delay := time.Duration(math.MaxInt64)
		if seconds <= uint64(math.MaxInt64/int64(time.Second)) {
			delay = time.Duration(seconds) * time.Second //nolint:gosec // Bounds checked above.
		}
		return &delay
	}
	if at, err := http.ParseTime(value); err == nil {
		delay := max(0, at.Sub(now))
		return &delay
	}
	return nil
}
