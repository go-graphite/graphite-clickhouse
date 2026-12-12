package render

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/limiter"
	"github.com/lomik/graphite-clickhouse/metrics"
)

func TestMain(m *testing.M) {
	// the render handler reports every request through ServeHTTP's deferred
	// metrics; without this the deferred SendRenderMetrics nil-derefs
	metrics.InitMetrics(nil, false, false)

	os.Exit(m.Run())
}

// TestRenderFinderHoldsOneSlot checks that the finder phase of a single
// /render/ request occupies at most one slot of the shared query limiter,
// whatever the number of targets. Taking a slot per target lets a request
// with more targets than the pool capacity occupy the whole pool and then
// wait on itself. While the finder queries are blocked in the ClickHouse
// stub, a second TryEnter on the same pool must succeed.
func TestRenderFinderHoldsOneSlot(t *testing.T) {
	const targetCount = 5

	qlimiter := limiter.NewLimiter(2, false, "render", "test")

	finderStarted := make(chan struct{}, targetCount)

	// the test controls when the blocked finder queries complete
	var releaseOnce sync.Once

	releaseCh := make(chan struct{})
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }

	defer release()

	chServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		if query == "" {
			body, _ := io.ReadAll(r.Body)
			query = string(body)
		}

		if strings.Contains(query, "SELECT Path FROM") {
			finderStarted <- struct{}{}

			<-releaseCh
		}

		_, _ = w.Write(nil)
	}))
	t.Cleanup(chServer.Close)

	cfg := config.New()
	cfg.ClickHouse.URL = chServer.URL
	// keeps the old per-target hold (and its timeout) observable quickly
	cfg.ClickHouse.IndexTimeout = 5 * time.Second
	cfg.ClickHouse.QueryParams = []config.QueryParam{
		{
			URL:         chServer.URL,
			DataTimeout: 15 * time.Second,
			Limiter:     qlimiter,
		},
	}

	h := NewHandler(cfg)

	form := url.Values{}
	form.Set("from", "1000")
	form.Set("until", "2000")
	form.Set("format", "pickle")

	for i := 0; i < targetCount; i++ {
		form.Add("target", fmt.Sprintf("target.%d", i))
	}

	r := httptest.NewRequest(http.MethodPost, "/render/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	w := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(w, r)
	}()

	// wait until finder queries are in flight in the stub; a slot is taken
	// before each query goroutine starts, so by now the finder phase has
	// taken its slot(s)
	for i := 0; i < 2; i++ {
		select {
		case <-finderStarted:
		case <-done:
			t.Fatalf("render request returned before finder queries reached ClickHouse: code %d", w.Code)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for finder queries to reach ClickHouse")
		}
	}

	// the request must hold at most one slot: a second TryEnter on the
	// capacity-2 pool has to succeed; a per-target slot hold exhausts the
	// pool and fails here
	tryErr := qlimiter.TryEnter(context.Background(), "render")
	if tryErr == nil {
		qlimiter.Leave(context.Background(), "render")
	}

	assert.NoError(t, tryErr, "finder phase must hold at most one limiter slot")

	release()

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("render request did not complete")
	}

	assert.NotEqual(t, http.StatusServiceUnavailable, w.Code,
		"request must not fail on the limiter")
	assert.NotContains(t, w.Body.String(), "timeout exceeded")
}

func Test_getCacheTimeout(t *testing.T) {
	cacheConfig := config.CacheConfig{
		ShortTimeoutSec:     60,
		ShortTimeoutStr:     "60",
		DefaultTimeoutSec:   300,
		DefaultTimeoutStr:   "300",
		ShortDuration:       3 * time.Hour,
		ShortUntilOffsetSec: 120,
	}

	now := int64(1636985018)

	tests := []struct {
		name    string
		now     time.Time
		from    int64
		until   int64
		want    int32
		wantStr string
	}{
		{
			name:    "short: from = now - 600, until = now - 120",
			now:     time.Unix(now, 0),
			from:    now - 600,
			until:   now - 120,
			want:    60,
			wantStr: "60",
		},
		{
			name:    "short: from = now - 10800",
			now:     time.Unix(now, 0),
			from:    now - 10800,
			until:   now,
			want:    60,
			wantStr: "60",
		},
		{
			name:    "short: from = now - 10810, until = now - 120",
			now:     time.Unix(now, 0),
			from:    now - 10800,
			until:   now - 120,
			want:    60,
			wantStr: "60",
		},
		{
			name:    "short: from = now - 10800, until now - 121",
			now:     time.Unix(now, 0),
			from:    now - 10800,
			until:   now - 121,
			want:    300,
			wantStr: "300",
		},
		{
			name:    "default: from = now - 10801",
			now:     time.Unix(now, 0),
			from:    now - 10801,
			until:   now,
			want:    300,
			wantStr: "300",
		},
		{
			name:    "short: from = now - 122, until = now - 121",
			now:     time.Unix(now, 0),
			from:    now - 122,
			until:   now - 121,
			want:    300,
			wantStr: "300",
		},
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("[%d] %s", i, tt.name), func(t *testing.T) {
			got, gotStr, _ := getCacheTimeout(tt.now, tt.from, tt.until, &cacheConfig)
			if got != tt.want {
				t.Errorf("getCacheTimeout() = %v, want %v", got, tt.want)
			}

			if gotStr != tt.wantStr {
				t.Errorf("getCacheTimeout() = %q, want %q", gotStr, tt.wantStr)
			}
		})
	}
}
