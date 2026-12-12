package data

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/rollup"
	"github.com/lomik/graphite-clickhouse/limiter"
	"github.com/lomik/graphite-clickhouse/metrics"
)

func Test_getDataTimeout(t *testing.T) {
	tests := []struct {
		name string
		cfg  *config.Config
		m    *MultiTarget
		want time.Duration
	}{
		{
			name: "one DataTimeout",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{
					From:  1647198000,
					Until: 1647234000,
				}: &Targets{},
			},
			want: time.Second,
		},
		{
			name: "default DataTimeout",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 1 hour - 1s
					From:  1647198000,
					Until: 1647201600 - 1,
				}: &Targets{},
			},
			want: time.Second,
		},
		{
			name: "1m DataTimeout (1 param), select 1h duration",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second * 10,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 1 hour
					From:  1647198000,
					Until: 1647201600,
				}: &Targets{},
			},
			want: time.Minute,
		},
		{
			name: "1m DataTimeout (2 param), select 1h duration",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
						{
							Duration:    time.Hour * 2,
							DataTimeout: 10 * time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 1 hour
					From:  1647198000,
					Until: 1647201600,
				}: &Targets{},
			},
			want: time.Minute,
		},
		{
			name: "10m DataTimeout (2 param), select 2h1s duration",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
						{
							Duration:    time.Hour * 2,
							DataTimeout: 10 * time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 2 hour 1s
					From:  1647198000,
					Until: 1647205201,
				}: &Targets{},
			},
			want: 10 * time.Minute,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := getDataTimeout(tt.cfg, tt.m); got != tt.want {
				t.Errorf("getDataTimeout() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestMultiTargetFetchHoldsOneSlot checks that the data phase of a single
// Fetch occupies at most one slot of the shared query limiter, whatever the
// number of timeframes. Taking a slot per timeframe lets a request with more
// timeframes than the pool capacity occupy the whole pool and then wait on
// itself. While the data queries are blocked in the ClickHouse stub, a second
// TryEnter on the same pool must succeed.
func TestMultiTargetFetchHoldsOneSlot(t *testing.T) {
	const timeFrameCount = 3

	qlimiter := limiter.NewLimiter(2, false, "render", "test")

	dataStarted := make(chan struct{}, timeFrameCount)

	// the test controls when the blocked data queries complete
	var releaseOnce sync.Once

	releaseCh := make(chan struct{})
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }

	defer release()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dataStarted <- struct{}{}

		<-releaseCh

		_, _ = w.Write(nil)
	}))
	t.Cleanup(srv.Close)

	// catch-all rollup rules, so prepareLookup works without a real rules file
	rollupRules, err := rollup.NewDefault(60, "avg")
	require.NoError(t, err)

	cfg := config.New()
	// unlimited, so checkMetricsLimitExceeded does not interfere
	cfg.Common.MaxMetricsPerTarget = 0
	// per-timeframe steps instead of the commonStep LCM coordination, so each
	// timeframe issues its own independent data query
	cfg.ClickHouse.InternalAggregation = false
	cfg.ClickHouse.URL = srv.URL
	// keeps the old per-timeframe hold (and its timeout) observable quickly
	cfg.ClickHouse.DataTimeout = 5 * time.Second
	cfg.ClickHouse.QueryParams = []config.QueryParam{
		{
			URL:         srv.URL,
			DataTimeout: 5 * time.Second,
			Limiter:     qlimiter,
		},
	}
	cfg.DataTable = []config.DataTable{
		{
			Table:                  "graphite_data",
			ContextMap:             map[string]bool{config.ContextGraphite: true},
			Rollup:                 rollupRules,
			RollupDefaultPrecision: 60,
			RollupDefaultFunction:  "avg",
			QueryMetrics:           metrics.InitQueryMetrics("multi_target_slot_test", nil),
		},
	}

	m := MultiTarget{}
	for i := 0; i < timeFrameCount; i++ {
		m[TimeFrame{From: int64(1000 + i*1000), Until: int64(2000 + i*1000), MaxDataPoints: 100}] =
			NewTargets([]string{"*.name.*"}, newAM())
	}

	var queueDuration time.Duration

	done := make(chan error, 1)
	go func() {
		_, err := m.Fetch(context.Background(), cfg, config.ContextGraphite, qlimiter, &queueDuration)
		done <- err
	}()

	// wait until data queries are in flight in the stub; a slot is taken
	// before each query goroutine starts, so by now the data phase has taken
	// its slot(s)
	for i := 0; i < 2; i++ {
		select {
		case <-dataStarted:
		case err := <-done:
			t.Fatalf("Fetch returned before data queries reached ClickHouse: %v", err)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for data queries to reach ClickHouse")
		}
	}

	// the request must hold at most one slot: a second TryEnter on the
	// capacity-2 pool has to succeed; a per-timeframe slot hold exhausts the
	// pool and fails here
	tryErr := qlimiter.TryEnter(context.Background(), "render")
	if tryErr == nil {
		qlimiter.Leave(context.Background(), "render")
	}

	assert.NoError(t, tryErr, "data phase must hold at most one limiter slot")

	release()

	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("Fetch did not complete")
	}
}
