package render

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v3pb "github.com/go-graphite/protocol/carbonapi_v3_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/clickhouse"
	"github.com/lomik/graphite-clickhouse/limiter"
	"github.com/lomik/graphite-clickhouse/metrics"
)

func TestMain(m *testing.M) {
	// the render handler reports every request through ServeHTTP's deferred
	// metrics; without this the deferred SendRenderMetrics nil-derefs
	metrics.InitMetrics(nil, false, false)

	os.Exit(m.Run())
}

// newTestHandler builds a Handler whose ClickHouse URL points at a fake server
// counting every request it receives
func newTestHandler(t *testing.T, maxTargetsPerRequest int) (*Handler, *atomic.Int64) {
	t.Helper()

	var chRequests atomic.Int64

	chServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chRequests.Add(1)

		_, _ = w.Write(nil)
	}))
	t.Cleanup(chServer.Close)

	cfg := config.New()
	cfg.Common.MaxTargetsPerRequest = maxTargetsPerRequest
	cfg.ClickHouse.URL = chServer.URL
	cfg.ClickHouse.QueryParams = []config.QueryParam{
		{
			URL:         chServer.URL,
			DataTimeout: time.Second,
			Limiter:     limiter.NoopLimiter{},
		},
	}

	return NewHandler(cfg), &chRequests
}

// TestRenderPanicAnswerIsGeneric proves the panic recovery answers a generic
// 500: the panic value and the stack trace must stay in the server-side log
// and never reach the client. The panic is injected through a config that
// sends the handler's main goroutine into GetQueryLimiter with an empty
// QueryParams slice (an index-out-of-range there stands in for any future
// main-goroutine panic).
func TestRenderPanicAnswerIsGeneric(t *testing.T) {
	h, _ := newTestHandler(t, 3)
	h.config.ClickHouse.QueryParams = nil

	form := url.Values{}
	form.Set("from", "1000")
	form.Set("until", "2000")
	form.Set("format", "pickle")
	form.Add("target", "a.b")

	r := httptest.NewRequest(http.MethodPost, "/render/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()

	h.ServeHTTP(w, r)

	assert.Equal(t, http.StatusInternalServerError, w.Code)

	body := w.Body.String()
	assert.Contains(t, body, "internal error")
	assert.NotContains(t, body, "Stack trace")
	assert.NotContains(t, body, "goroutine")
	assert.NotContains(t, body, "index out of range")
}

// panicOnSetCache is a cache.BytesCache whose Set panics; it injects a panic
// into the finder goroutines of the render handler.
type panicOnSetCache struct{}

func (panicOnSetCache) Get(string) ([]byte, error) { return nil, nil } // miss

func (panicOnSetCache) Set(string, []byte, int32) { panic("cache set exploded") }

// TestRenderFinderPanicBecomesError proves a panic inside a finder goroutine
// (finder.Find or the cache write around it) is recovered, logged with its
// stack and turned into an error result for that target: the request answers
// 500 instead of the panic killing the whole process.
func TestRenderFinderPanicBecomesError(t *testing.T) {
	chServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(nil)
	}))
	t.Cleanup(chServer.Close)

	cfg := config.New()
	cfg.ClickHouse.URL = chServer.URL
	cfg.ClickHouse.QueryParams = []config.QueryParam{
		{
			URL:         chServer.URL,
			DataTimeout: time.Second,
			Limiter:     limiter.NoopLimiter{},
		},
	}
	// a non-default finder-cache TTL, so the finder phase writes through the
	// cache and hits the panicking Set
	cfg.Common.FindCache = panicOnSetCache{}
	cfg.Common.FindCacheConfig.DefaultTimeoutSec = 300

	h := NewHandler(cfg)

	form := url.Values{}
	form.Set("from", "1000")
	form.Set("until", "2000")
	form.Set("format", "pickle")
	form.Add("target", "a.b")

	r := httptest.NewRequest(http.MethodPost, "/render/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()

	h.ServeHTTP(w, r)

	assert.Equal(t, http.StatusInternalServerError, w.Code)

	body := w.Body.String()
	assert.NotContains(t, body, "Stack trace")
	assert.NotContains(t, body, "goroutine")
	assert.NotContains(t, body, "cache set exploded")
}

func TestRenderRejectsTooManyTargets(t *testing.T) {
	h, chRequests := newTestHandler(t, 3)

	form := url.Values{}
	form.Set("from", "1000")
	form.Set("until", "2000")
	form.Set("format", "pickle")

	for _, target := range []string{"a.b", "c.d", "e.f", "g.h"} {
		form.Add("target", target)
	}

	r := httptest.NewRequest(http.MethodPost, "/render/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	w := httptest.NewRecorder()

	h.ServeHTTP(w, r)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "too many targets in request: 4 > 3")
	assert.Equal(t, int64(0), chRequests.Load(), "finder must not query ClickHouse")
}

func TestRenderRejectsTooManyTargetsProtobuf(t *testing.T) {
	h, chRequests := newTestHandler(t, 3)

	var mfr v3pb.MultiFetchRequest
	for _, target := range []string{"a.b", "c.d", "e.f", "g.h"} {
		mfr.Metrics = append(mfr.Metrics, v3pb.FetchRequest{
			PathExpression: target,
			StartTime:      1000,
			StopTime:       2000,
			MaxDataPoints:  100,
		})
	}

	body, err := mfr.Marshal()
	require.NoError(t, err)

	r := httptest.NewRequest(http.MethodPost, "/render/?format=carbonapi_v3_pb", bytes.NewReader(body))

	w := httptest.NewRecorder()

	h.ServeHTTP(w, r)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "too many targets in request: 4 > 3")
	assert.Equal(t, int64(0), chRequests.Load(), "finder must not query ClickHouse")
}

func TestRenderAllowsTargetsWithinLimit(t *testing.T) {
	h, chRequests := newTestHandler(t, 3)

	form := url.Values{}
	form.Set("from", "1000")
	form.Set("until", "2000")
	form.Set("format", "pickle")
	form.Add("target", "a.b")
	form.Add("target", "c.d")

	r := httptest.NewRequest(http.MethodPost, "/render/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	w := httptest.NewRecorder()

	h.ServeHTTP(w, r)

	// the request passes the target cap and reaches the fake ClickHouse;
	// it must not be rejected as an over-limit request
	assert.NotContains(t, w.Body.String(), "too many targets")
	assert.NotEqual(t, http.StatusBadRequest, w.Code)
	assert.NotZero(t, chRequests.Load())
}

func TestRenderRejectsInvertedRange(t *testing.T) {
	h, chRequests := newTestHandler(t, 0)

	form := url.Values{}
	form.Set("from", "200")
	form.Set("until", "100")
	form.Set("format", "pickle")
	form.Add("target", "a.b")

	r := httptest.NewRequest(http.MethodPost, "/render/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	w := httptest.NewRecorder()

	h.ServeHTTP(w, r)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), clickhouse.ErrInvalidTimeRange.Error())
	assert.Equal(t, int64(0), chRequests.Load(), "must not query ClickHouse for an inverted range")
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
