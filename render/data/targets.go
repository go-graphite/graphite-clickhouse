package data

import (
	"fmt"
	"time"

	v3pb "github.com/go-graphite/protocol/carbonapi_v3_pb"
	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/rollup"
	"github.com/lomik/graphite-clickhouse/metrics"
	"github.com/lomik/graphite-clickhouse/pkg/alias"
)

const graphiteConsolidationFunction = "consolidateBy"

type FilteringFunctionsByTarget map[string][]*v3pb.FilteringFunction
type Cache struct {
	Cached     bool
	TS         int64 // cached timestamp
	Timeout    int32
	TimeoutStr string
	Key        string // cache key
	M          *metrics.CacheMetric
}

// Targets represents requested metrics
type Targets struct {
	// List contains queried metrics, e.g. [metric.{name1,name2}, metric.name[3-9]]
	List   []string
	Cache  []Cache
	Cached bool // all is cached
	// AM stores found expanded metrics
	AM                         *alias.Map
	filteringFunctionsByTarget FilteringFunctionsByTarget
	pointsTable                string
	isReverse                  bool
	rollupRules                *rollup.Rules
	rollupUseReverted          bool
	queryMetrics               *metrics.QueryMetrics
}

func NewTargets(list []string, am *alias.Map) *Targets {
	targets := &Targets{
		List:                       list,
		Cache:                      make([]Cache, len(list)),
		AM:                         am,
		filteringFunctionsByTarget: make(FilteringFunctionsByTarget),
	}

	return targets
}

func NewTargetsOne(target string, capacity int, am *alias.Map) *Targets {
	list := make([]string, 1, capacity)
	list[0] = target
	targets := &Targets{
		List:                       list,
		Cache:                      make([]Cache, len(list)),
		AM:                         am,
		filteringFunctionsByTarget: make(FilteringFunctionsByTarget),
	}

	return targets
}

func (tt *Targets) Append(target string) {
	tt.List = append(tt.List, target)
	tt.Cache = append(tt.Cache, Cache{})
}

func (tt *Targets) SetFilteringFunctions(target string, filteringFunctions []*v3pb.FilteringFunction) {
	tt.filteringFunctionsByTarget[target] = filteringFunctions
}

func (tt *Targets) selectDataTable(cfg *config.Config, tf *TimeFrame, context string) error {
	now := time.Now().Unix()

TableLoop:
	for i := 0; i < len(cfg.DataTable); i++ {
		t := &cfg.DataTable[i]

		if !t.ContextMap[context] {
			continue TableLoop
		}

		if t.MaxInterval != 0 && (tf.Until-tf.From) > int64(t.MaxInterval.Seconds()) {
			continue TableLoop
		}

		if t.MinInterval != 0 && (tf.Until-tf.From) < int64(t.MinInterval.Seconds()) {
			continue TableLoop
		}

		if t.MaxAge != 0 && tf.From < now-int64(t.MaxAge.Seconds()) {
			continue TableLoop
		}

		if t.MinAge != 0 && tf.Until > now-int64(t.MinAge.Seconds()) {
			continue TableLoop
		}

		if t.TargetMatchAllRegexp != nil {
			for j := 0; j < len(tt.List); j++ {
				if !t.TargetMatchAllRegexp.MatchString(tt.List[j]) {
					continue TableLoop
				}
			}
		}

		if t.TargetMatchAnyRegexp != nil {
			matched := false
		TargetsLoop:
			for j := 0; j < len(tt.List); j++ {
				if t.TargetMatchAnyRegexp.MatchString(tt.List[j]) {
					matched = true
					break TargetsLoop
				}
			}
			if !matched {
				continue TableLoop
			}
		}
		tt.pointsTable = t.Table
		tt.isReverse = t.Reverse
		tt.rollupUseReverted = t.RollupUseReverted
		tt.rollupRules = t.Rollup.Rules()
		tt.queryMetrics = t.QueryMetrics
		return nil
	}

	return fmt.Errorf("data tables is not specified for context %q with interval %ds%s",
		context, tf.Until-tf.From, targetsSuffix(tt.List),
	)
}

// targetsSuffix appends the first and last queried target to error messages
// for long target lists; short or empty lists add nothing (and must never be
// indexed).
func targetsSuffix(list []string) string {
	if len(list) < 4 {
		return ""
	}

	return fmt.Sprintf(" with targets: first: %q, last: %q", list[0], list[len(list)-1])
}

func (tt *Targets) GetRequestedAggregation(target string) (string, error) {
	if ffs, ok := tt.filteringFunctionsByTarget[target]; !ok {
		return "", nil
	} else {
		for _, filteringFunc := range ffs {
			ffName := filteringFunc.GetName()
			ffArgs := filteringFunc.GetArguments()

			if ffName != graphiteConsolidationFunction {
				continue
			}

			if len(ffArgs) < 1 {
				return "", fmt.Errorf("no argumets were provided to consolidateBy function")
			}

			switch ffArgs[0] {
			// 'last' in graphite == clickhouse aggregate function 'anyLast'
			case "last":
				return "anyLast", nil
			// 'first' in graphite == clickhouse aggregate function 'any'
			case "first":
				return "any", nil
			// Graphite standard supports both average and avg.
			// It is the only aggregation that has two aliases.
			// https://graphite.readthedocs.io/en/latest/functions.html#graphite.render.functions.consolidateBy
			case "average":
				return "avg", nil
			// avg, sum, max, min have the same name in clickhouse
			case "avg", "sum", "max", "min":
				return ffArgs[0], nil
			default:
				return "",
					fmt.Errorf(
						"unknown \"%s\" argument function (allowed argumets are: 'avg', 'average', 'sum', 'max', 'min', 'last', 'first'): recieved %s",
						graphiteConsolidationFunction,
						ffArgs[0],
					)
			}
		}
	}

	return "", nil
}
