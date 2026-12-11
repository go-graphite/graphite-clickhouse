package finder

import (
	"context"
	"regexp"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/metrics"
)

type BlacklistFinder struct {
	wrapped   Finder
	blacklist []*regexp.Regexp // config
	matched   bool
}

func WrapBlacklist(f Finder, blacklist []*regexp.Regexp) *BlacklistFinder {
	return &BlacklistFinder{
		wrapped:   f,
		blacklist: blacklist,
	}
}

// Blacklisted reports whether path matches any of the deny expressions of
// [common] target-blacklist. It is applied to paths as resolved by a finder
// (or as read from the index and the tagged table), so equivalent glob
// spellings of a denied metric cannot bypass the deny list.
func Blacklisted(blacklist []*regexp.Regexp, path []byte) bool {
	for i := 0; i < len(blacklist); i++ {
		if blacklist[i].Match(path) {
			return true
		}
	}

	return false
}

func (p *BlacklistFinder) Execute(ctx context.Context, config *config.Config, query string, from int64, until int64) (err error) {
	for i := 0; i < len(p.blacklist); i++ {
		if p.blacklist[i].MatchString(query) {
			p.matched = true
			return
		}
	}

	return p.wrapped.Execute(ctx, config, query, from, until)
}

func (p *BlacklistFinder) List() [][]byte {
	if p.matched {
		return [][]byte{}
	}

	return p.filter(p.wrapped.List())
}

// For Render
func (p *BlacklistFinder) Series() [][]byte {
	if p.matched {
		return [][]byte{}
	}

	return p.filter(p.wrapped.Series())
}

// filter drops every resolved row the deny list rejects. Rows are matched
// exactly as the wrapped finder returns them: tagged rows keep their encoded
// name?tag=value form.
func (p *BlacklistFinder) filter(rows [][]byte) [][]byte {
	if len(p.blacklist) == 0 || len(rows) == 0 {
		return rows
	}

	res := make([][]byte, 0, len(rows))

	for i := range rows {
		if Blacklisted(p.blacklist, rows[i]) {
			continue
		}

		res = append(res, rows[i])
	}

	return res
}

func (p *BlacklistFinder) Abs(v []byte) []byte {
	return p.wrapped.Abs(v)
}

func (p *BlacklistFinder) Bytes() ([]byte, error) {
	return nil, ErrNotImplemented
}

func (p *BlacklistFinder) Stats() []metrics.FinderStat {
	return p.wrapped.Stats()
}
