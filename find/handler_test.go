package find

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lomik/graphite-clickhouse/config"
)

type clickhouseMock struct {
	requestLog chan []byte
}

func (m *clickhouseMock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)

	if m.requestLog != nil {
		m.requestLog <- body
	}
}

func TestFind(t *testing.T) {
	testCase := func(findQuery, expectedClickHouseQuery string) {
		requestLog := make(chan []byte, 1)
		m := &clickhouseMock{
			requestLog: requestLog,
		}

		srv := httptest.NewServer(m)
		defer srv.Close()

		cfg := config.New()
		cfg.ClickHouse.URL = srv.URL

		handler := NewHandler(cfg)
		w := httptest.NewRecorder()
		r := httptest.NewRequest(
			http.MethodGet,
			"http://localhost/metrics/find/?local=1&format=pickle&query="+findQuery,
			nil,
		)

		handler.ServeHTTP(w, r)

		chQuery := <-requestLog

		if string(chQuery) != expectedClickHouseQuery {
			t.Fatalf("%#v (actual) != %#v (expected)", string(chQuery), expectedClickHouseQuery)
		}
	}

	testCase(
		"host.top.cpu.cpu%2A",
		"SELECT Path FROM graphite_index WHERE ((Level=20004) AND (Path LIKE 'host.top.cpu.cpu%')) AND (Date='1970-02-12') GROUP BY Path FORMAT TabSeparatedRaw",
	)

	testCase(
		"host.?cpu",
		"SELECT Path FROM graphite_index WHERE ((Level=20002) AND (Path LIKE 'host.%' AND match(Path, '^host[.][^.]cpu[.]?$'))) AND (Date='1970-02-12') GROUP BY Path FORMAT TabSeparatedRaw",
	)
}

// TestFindHandlerUsesFindLimiter checks that /metrics/find/ is gated by the
// find budget (find-*-queries), not the tags budget: with the only slot of
// the find limiter held, a find request must fail with 503 instead of
// reaching ClickHouse through the (disabled) tags limiter.
func TestFindHandlerUsesFindLimiter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(nil) // empty index response
	}))
	defer srv.Close()

	cfgBody := []byte(fmt.Sprintf(`
[clickhouse]
	url = %q
	index = "graphite"
	index-timeout = "500ms"
	find-concurrent-queries = 1
	tags-concurrent-queries = 0
`, srv.URL))

	cfg, _, err := config.Unmarshal(cfgBody, false)
	require.NoError(t, err)

	// the find budget has exactly one slot; the tags budget is disabled
	findLimiter := cfg.GetUserFindLimiter("")
	require.True(t, findLimiter.Enabled())
	assert.False(t, cfg.GetUserTagsLimiter("").Enabled())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// hold the only slot of the find limiter
	require.NoError(t, findLimiter.Enter(ctx, "find"))

	handler := NewHandler(cfg)
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "http://localhost/metrics/find/?format=json&query=*", nil)

	handler.ServeHTTP(w, r)

	findLimiter.Leave(ctx, "find")

	assert.Equal(t, http.StatusServiceUnavailable, w.Code,
		"/metrics/find/ must be gated by the find limiter, not the tags one")
}
