package finder

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The raw-query match operates on the request text, which can be an
// equivalent glob spelling of a denied path (secr[e]t.cpu). The resolved
// rows must still be filtered.
func TestBlacklistFilterResolvedGlob(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	blacklist := []*regexp.Regexp{regexp.MustCompile(`^secret\.`)}

	f := WrapBlacklist(
		NewMockFinder([][]byte{
			[]byte("secret.cpu"),
			[]byte("public.cpu"),
		}),
		blacklist,
	)

	// the raw query does not match the blacklist regex, so it is forwarded
	err := f.Execute(context.Background(), config.New(), "secr[e]t.cpu", 0, 0)
	require.NoError(err)

	assert.Equal([][]byte{[]byte("public.cpu")}, f.List())
	assert.Equal([][]byte{[]byte("public.cpu")}, f.Series())
}

// Unrelated rows must survive, including encoded tagged rows whose tag
// values merely contain the denied prefix, and denied-looking substrings.
func TestBlacklistFilterKeepsNonMatching(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	blacklist := []*regexp.Regexp{regexp.MustCompile(`^secret\.`)}

	rows := [][]byte{
		[]byte("public.cpu"),
		[]byte("cpu?host=secret"),
		[]byte("a.secret.b"),
	}

	f := WrapBlacklist(NewMockFinder(rows), blacklist)

	err := f.Execute(context.Background(), config.New(), "public.cpu", 0, 0)
	require.NoError(err)

	// none of these rows matches ^secret\. , all must survive
	assert.Equal(rows, f.List())
	assert.Equal(rows, f.Series())
}

// Defence in depth: a raw query that matches the blacklist still
// short-circuits with an empty answer.
func TestBlacklistExecuteRawMatchShortCircuits(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	blacklist := []*regexp.Regexp{regexp.MustCompile(`^secret\.`)}

	m := NewMockFinder([][]byte{[]byte("secret.cpu")})
	f := WrapBlacklist(m, blacklist)

	err := f.Execute(context.Background(), config.New(), "secret.cpu", 0, 0)
	require.NoError(err)
	assert.Equal("", m.query) // wrapped finder was never executed

	assert.Equal([][]byte{}, f.List())
	assert.Equal([][]byte{}, f.Series())
}

// The tagged branch of FindTagged (used by seriesByTag and prometheus
// remote_read) must honour the deny list on resolved paths.
func TestFindTaggedAppliesBlacklist(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		_, _ = w.Write([]byte("secret.x?a=b\npublic.x?a=b\n"))
	}))
	defer srv.Close()

	cfg := config.New()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.Common.Blacklist = []*regexp.Regexp{regexp.MustCompile(`^secret\.`)}

	res, err := FindTagged(
		context.Background(),
		cfg,
		[]TaggedTerm{{Key: "__name__", Op: TaggedTermEq, Value: "x"}},
		0,
		0,
	)
	require.NoError(err)

	// matched against the encoded rows exactly as the finder returns them
	assert.Equal([][]byte{[]byte("public.x?a=b")}, res.List())
	assert.Equal([][]byte{[]byte("public.x?a=b")}, res.Series())
}
