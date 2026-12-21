package retry

import (
	"net/http"
	"testing"
	"time"
)

func TestHTTPStatus(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name   string
		code   int
		header string
		retry  bool
		has    bool
		delay  time.Duration
	}{
		{"503", 503, "", true, false, 0},
		{"400", 400, "1", false, false, 0},
		{"408", 408, "", false, false, 0},
		{"seconds", 429, "3", true, true, 3 * time.Second},
		{"zero", 429, "0", true, true, 0},
		{"date", 429, now.Add(5 * time.Second).Format(http.TimeFormat), true, true, 5 * time.Second},
		{"old date", 429, now.Add(-time.Minute).Format(http.TimeFormat), true, true, 0},
		{"malformed", 429, "-3", true, false, 0},
		{"missing", 429, "", true, false, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := HTTPStatus(tt.code, tt.header, now)
			if got.Retry != tt.retry || (got.RetryAfter != nil) != tt.has {
				t.Fatalf("decision = %+v, want retry=%v with server delay=%v", got, tt.retry, tt.has)
			}
			if got.RetryAfter != nil && *got.RetryAfter != tt.delay {
				t.Errorf("delay = %s, want %s", *got.RetryAfter, tt.delay)
			}
		})
	}
}
