package data

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/errs"
	"github.com/lomik/graphite-clickhouse/metrics"
	"github.com/lomik/graphite-clickhouse/pkg/alias"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckMetricsLimitCountsDuplicates(t *testing.T) {
	cfg := config.New()
	cfg.Common.MaxMetricsPerTarget = 5

	targets := NewTargets([]string{"dup.target"}, alias.New())
	res := dupFinderResult{}

	for i := 0; i < 6; i++ {
		targets.AM.MergeTarget(res, "dup.target", false)
	}

	// one distinct metric name, received six times
	assert.Equal(t, 1, targets.AM.Len())
	assert.Equal(t, 6, targets.AM.Size())

	m := MultiTarget{
		TimeFrame{From: 1000, Until: 2000, MaxDataPoints: 100}: targets,
	}

	err := m.checkMetricsLimitExceeded(cfg.Common.MaxMetricsPerTarget)
	require.Error(t, err)

	var e errs.ErrorWithCode

	assert.True(t, errors.As(err, &e))
	assert.Contains(t, e.Error(), "metrics limit exceeded")
	assert.Equal(t, http.StatusForbidden, e.Code)
}

func TestCheckMetricsLimitWithinLimit(t *testing.T) {
	cfg := config.New()
	cfg.Common.MaxMetricsPerTarget = 5

	targets := NewTargets([]string{"dup.target"}, alias.New())
	res := dupFinderResult{}

	for i := 0; i < 5; i++ {
		targets.AM.MergeTarget(res, "dup.target", false)
	}

	m := MultiTarget{
		TimeFrame{From: 1000, Until: 2000, MaxDataPoints: 100}: targets,
	}

	assert.NoError(t, m.checkMetricsLimitExceeded(cfg.Common.MaxMetricsPerTarget))
}

// dupFinderResult is a finder.Result yielding a single metric for every
// MergeTarget call
type dupFinderResult struct{}

func (dupFinderResult) List() [][]byte              { return nil }
func (dupFinderResult) Series() [][]byte            { return [][]byte{[]byte("dup.metric")} }
func (dupFinderResult) Abs(s []byte) []byte         { return s }
func (dupFinderResult) Bytes() ([]byte, error)      { return nil, nil }
func (dupFinderResult) Stats() []metrics.FinderStat { return nil }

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
