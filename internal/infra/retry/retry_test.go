package retry

import (
	"context"
	"errors"
	"math"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newTestPolicy(t *testing.T) Policy {
	t.Helper()
	p, err := New(Config{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestBackoff(t *testing.T) {
	p := newTestPolicy(t)
	for index, want := range []time.Duration{100, 200, 400, 800, 1600, 2000} {
		if got := p.delay(index, 0.5); got != want*time.Millisecond {
			t.Errorf("retry %d: delay = %s, want %dms", index, got, want)
		}
	}
	for _, tt := range []struct {
		index  int
		sample float64
		want   time.Duration
	}{
		{0, 0, 80 * time.Millisecond},
		{0, 1, 120 * time.Millisecond},
		{1, 0, 160 * time.Millisecond},
		{1, 1, 240 * time.Millisecond},
		{10, 1, 2 * time.Second},
		{math.MaxInt, 1, 2 * time.Second},
	} {
		if got := p.delay(tt.index, tt.sample); got != tt.want {
			t.Errorf("retry %d with sample %g: delay = %s, want %s", tt.index, tt.sample, got, tt.want)
		}
	}
	if got := p.Delay(2); got < 320*time.Millisecond || got > 480*time.Millisecond {
		t.Errorf("jittered delay %s outside range", got)
	}
}

func TestDoRespectsAttemptLimitAndRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestPolicy(t)
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		busy := errors.New("busy")
		calls := 0
		err := p.Do(ctx, func(context.Context) error {
			want := time.Duration(calls) * 3 * time.Second
			if got := time.Since(start); got != want {
				t.Errorf("attempt %d started at %s, want %s", calls+1, got, want)
			}
			calls++
			return busy
		}, func(error) Decision { return HTTPStatus(http.StatusTooManyRequests, "3", time.Now()) })
		if !errors.Is(err, busy) || calls != 3 {
			t.Fatalf("got %d calls and %v, want three attempts and the last error", calls, err)
		}
	})
}

func TestDoDoesNotRetryPermanentErrors(t *testing.T) {
	badRequest := errors.New("bad request")
	calls := 0
	err := newTestPolicy(t).Do(t.Context(), func(context.Context) error {
		calls++
		return badRequest
	}, func(error) Decision { return HTTPStatus(http.StatusBadRequest, "", time.Time{}) })
	if !errors.Is(err, badRequest) || calls != 1 {
		t.Fatalf("got %d calls and %v, want one attempt and the original error", calls, err)
	}
}

func TestDoStopsAfterSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := newTestPolicy(t).Do(t.Context(), func(context.Context) error {
			calls++
			if calls == 1 {
				return errors.New("temporary timeout")
			}
			return nil
		}, func(error) Decision { return Decision{Retry: true} })
		if err != nil || calls != 2 {
			t.Fatalf("got %d calls and %v, want two calls and success", calls, err)
		}
	})
}

func TestDoInterruptsBackoff(t *testing.T) {
	for _, tt := range []struct {
		name    string
		timeout time.Duration
		cancel  bool
		want    error
	}{
		{"cancelled", time.Second, true, context.Canceled},
		{"deadline", time.Millisecond, false, context.DeadlineExceeded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), tt.timeout)
				defer cancel()
				p := newTestPolicy(t)
				calls := 0
				result := make(chan error, 1)
				go func() {
					result <- p.Do(ctx, func(context.Context) error {
						calls++
						return errors.New("temporary")
					}, func(error) Decision { return Decision{Retry: true} })
				}()
				synctest.Wait()
				if tt.cancel {
					cancel()
				}
				if err := <-result; !errors.Is(err, tt.want) || calls != 1 {
					t.Fatalf("got %d calls and %v, want one call and %v", calls, err, tt.want)
				}
			})
		})
	}
}
