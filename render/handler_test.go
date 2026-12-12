package render

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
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
