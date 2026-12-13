package where

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/lomik/graphite-clickhouse/helper/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGlobExpandSimple(t *testing.T) {
	tests := []struct {
		value   string
		want    []string
		wantErr bool
	}{
		{"{a,bc,d}", []string{"a", "bc", "d"}, false},
		{"S{a,bc,d}", []string{"Sa", "Sbc", "Sd"}, false},
		{"{a,bc,d}E", []string{"aE", "bcE", "dE"}, false},
		{"S{a,bc,d}E", []string{"SaE", "SbcE", "SdE"}, false},
		{"S{a,bc,d}E{f,h}", []string{"SaEf", "SaEh", "SbcEf", "SbcEh", "SdEf", "SdEh"}, false},
		{"test{a,b}", []string{"testa", "testb"}, false},
		{"S{a,bc,d}}E{f,h}", nil, true}, //error
		{"S{{a,bc,d}E{f,h}", nil, true}, //error
	}
	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			var got []string

			err := GlobExpandSimple(tt.value, "", &got)
			if tt.wantErr {
				assert.Error(t, err, "Expand() not returns error for %v", tt.value)
			} else {
				assert.NoErrorf(t, err, "Expand() returns error %v for %v", err, tt.value)
			}

			assert.Equal(t, tt.want, got, "Expand() result")
		})
	}
}

func TestGlobExpandSimpleCap(t *testing.T) {
	// 10 brace groups expand to 2^10 = 1024 values: exactly at the
	// cap, the expansion must still succeed
	t.Run("at cap", func(t *testing.T) {
		var got []string
		err := GlobExpandSimple(strings.Repeat("{a,b}", 10), "", &got)
		assert.NoError(t, err)
		assert.Equal(t, 1024, len(got))
	})

	// 11 brace groups would expand to 2^11 = 2048 values: over the cap
	// the expansion must fail with HTTP 400 instead of exhausting memory
	t.Run("over cap", func(t *testing.T) {
		var got []string
		err := GlobExpandSimple(strings.Repeat("{a,b}", 11), "", &got)
		require.Error(t, err)
		assert.LessOrEqual(t, len(got), 1024)

		var coded errs.ErrorWithCode

		require.ErrorAs(t, err, &coded)
		assert.Equal(t, http.StatusBadRequest, coded.Code)
		// the message must track the constant, not a hardcoded number
		assert.EqualError(t, err, fmt.Sprintf("glob expands to more than %d values", MaxGlobExpansion))
	})
}

// TestLikeEscapeLayerOrder pins the escaping layers of likeEscape: the LIKE
// layer (escape \, _ and % with a backslash) is applied FIRST, then the
// string-literal escape. With the layers the other way round, metacharacter
// inputs like `\_` lose their LIKE escape and over-match by one character.
func TestLikeEscapeLayerOrder(t *testing.T) {
	// Every backslash of the LIKE layer is doubled again by the
	// string-literal escape, hence the counts below.
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			// LIKE layer \\\_ ; literal layer six backslashes + _
			name: "backslash-underscore stays literal",
			in:   `\_`,
			want: strings.Repeat(`\`, 6) + `_`,
		},
		{
			// LIKE layer \\\% ; literal layer six backslashes + %
			name: "backslash-percent stays literal",
			in:   `\%`,
			want: strings.Repeat(`\`, 6) + `%`,
		},
		{
			// LIKE layer \\ ; literal layer four backslashes
			name: "lone backslash stays literal",
			in:   `\`,
			want: strings.Repeat(`\`, 4),
		},
		{
			name: "underscore stays literal",
			in:   `_`,
			want: strings.Repeat(`\`, 2) + `_`,
		},
		{
			name: "percent stays literal",
			in:   `%`,
			want: strings.Repeat(`\`, 2) + `%`,
		},
		{
			name: "quote is escaped for the string literal",
			in:   `'`,
			want: `\'`,
		},
		{
			name: "plain text is untouched",
			in:   `abc`,
			want: `abc`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, likeEscape(tt.in))
		})
	}
}

func TestGlobToRegexp(t *testing.T) {
	table := []struct {
		glob   string
		regexp string
	}{
		{`test.*.foo`, `test[.]([^.]*?)[.]foo`},
		{`test.{foo,bar}`, `test[.](foo|bar)`},
		{`test?.foo`, `test[^.][.]foo`},
		{`test?.$foo`, `test[^.][.][$]foo`},
	}

	for _, test := range table {
		testName := fmt.Sprintf("glob: %#v", test.glob)
		regexp := GlobToRegexp(test.glob)
		assert.Equal(t, test.regexp, regexp, testName)
	}
}

func TestNonRegexpPrefix(t *testing.T) {
	table := []struct {
		expr   string
		prefix string
	}{
		{`test[.]([^.]*?)[.]foo`, `test`},
		{`__name__=cpu.load`, `__name__=cpu`},
		{`__name__=~(cpu|mem)`, `__name__=~`},
		{`__name__=~cpu|mem`, `__name__=~`},
		{`__name__=~^host`, `__name__=~`},
	}

	for _, test := range table {
		testName := fmt.Sprintf("expr: %#v", test.expr)
		prefix := NonRegexpPrefix(test.expr)
		assert.Equal(t, test.prefix, prefix, testName)
	}
}

func TestMaxWildcardDistance(t *testing.T) {
	table := []struct {
		glob string
		dist int
	}{
		{`a.b.c.d.e`, -1},
		{`test.*.foo.bar`, 2},
		{`test.foo.*.*.bar.count`, 2},
		{`test.foo.bar.*.bar.foo.test`, 3},
		{`test.foo.bar.foobar.*.middle.*.foobar.bar.foo.test`, 4},
		{`*.test.foo.bar.*`, 0},
	}

	for _, test := range table {
		testName := fmt.Sprintf("glob: %#v", test.glob)
		dist := MaxWildcardDistance(test.glob)
		assert.Equal(t, test.dist, dist, testName)
	}
}

func TestQuoteRegexEscapesKey(t *testing.T) {
	out := quoteRegex("k'||1=1--", "a")

	// the key is rendered as escape(regexp.QuoteMeta(key)): QuoteMeta turns
	// each '|' into '\|', escape then doubles every backslash and escapes
	// the SQL quote
	assert.Equal(t, `'^k\'\\|\\|1=1--=.*a'`, out)

	// exactly the two wrapping quotes are unescaped; the quote coming from
	// the key is escaped and therefore inert
	assert.Equal(t, 2, strings.Count(out, "'")-strings.Count(out, `\'`))
}

func TestMatchEmptyValueEscapesKey(t *testing.T) {
	out := Match("Tag1", "k'x", "")

	assert.Contains(t, out, `LIKE 'k\'x=%'`)

	// only the two wrapping quotes are unescaped
	assert.Equal(t, 2, strings.Count(out, "'")-strings.Count(out, `\'`))
}
