package autocomplete

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/date"
	chtest "github.com/lomik/graphite-clickhouse/helper/tests/clickhouse"
	"github.com/lomik/graphite-clickhouse/metrics"
	"github.com/stretchr/testify/assert"
)

func NewRequest(method, url string, body io.Reader) *http.Request {
	r, _ := http.NewRequest(method, url, body)

	return r
}

type testStruct struct {
	request     *http.Request
	wantCode    int
	want        string
	wantContent string
}

func testResponce(t *testing.T, step int, h *Handler, tt *testStruct, wantCachedFind string) {
	w := httptest.NewRecorder()

	h.ServeHTTP(w, tt.request)

	s := w.Body.String()

	assert.Equalf(t, tt.wantCode, w.Code, "code mismatch step %d\n,%s", step, s)

	if w.Code == http.StatusOK {
		if tt.wantContent != "" {
			contentType := w.Header().Get("Content-Type")
			assert.Equalf(t, tt.wantContent, contentType, "content type mismatch, step %d", step)
		}

		cachedFindHeader := w.Header().Get("X-Cached-Find")
		assert.Equalf(t, cachedFindHeader, wantCachedFind, "cached find '%s' mismatch, want be %v, step %d", cachedFindHeader, wantCachedFind, step)

		assert.Equalf(t, tt.want, s, "Step %d", step)
	}
}

func TestTaggedKeyInjective(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}
	defer func() { timeNow = time.Now }()

	const (
		truncateSec = int32(300)
		fromDate    = "2024-05-01"
		untilDate   = "2024-05-08"
	)

	// A request asking for tagPrefix "ho" filtered by expr may share the
	// serialized bytes of a request whose tagPrefix embeds that same
	// serialization. Distinct requests must never collide on one key.
	k1, _ := taggedKey("tags;", truncateSec, fromDate, untilDate, "", []string{"name=~foo.*"}, "ho", 10000)
	k2, _ := taggedKey("tags;", truncateSec, fromDate, untilDate, "", nil, "ho;expr='name=~foo.*'", 10000)
	assert.NotEqual(t, k1, k2)

	// The same trick against valuePrefix. The tag field must stay empty so
	// that, under the old unescaped concatenation, nothing sits between the
	// valuePrefix and expr fields -- the pair below collides on the very key
	// bytes the pre-length-prefix encoding produced.
	v1, _ := taggedValuesKey("values;", truncateSec, fromDate, untilDate, "", []string{"name=~foo.*"}, "ho", 10000)
	v2, _ := taggedValuesKey("values;", truncateSec, fromDate, untilDate, "", nil, "ho;expr='name=~foo.*'", 10000)
	assert.NotEqual(t, v1, v2)

	// The same trick against the tag itself
	k3, _ := taggedKey("tags;", truncateSec, fromDate, untilDate, "dc=a", []string{"host=b"}, "", 100)
	k4, _ := taggedKey("tags;", truncateSec, fromDate, untilDate, "dc=a;expr='host=b'", nil, "", 100)
	assert.NotEqual(t, k3, k4)

	v3, _ := taggedValuesKey("values;", truncateSec, fromDate, untilDate, "dc=a", []string{"host=b"}, "", 100)
	v4, _ := taggedValuesKey("values;", truncateSec, fromDate, untilDate, "dc=a;expr='host=b'", nil, "", 100)
	assert.NotEqual(t, v3, v4)

	// An expr value may not swallow the tail of the key
	e1, _ := taggedKey("tags;", truncateSec, fromDate, untilDate, "", []string{"a=b';ts=0;"}, "", 100)
	e2, _ := taggedKey("tags;", truncateSec, fromDate, untilDate, "", nil, "", 100)
	assert.NotEqual(t, e1, e2)
}

func TestTaggedKeyStable(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}
	defer func() { timeNow = time.Now }()

	const truncateSec = int32(300)

	k1, t1 := taggedKey("tags;", truncateSec, "2024-05-01", "2024-05-08", "dc", []string{"a=b", "c=d"}, "ho", 10000)
	k2, t2 := taggedKey("tags;", truncateSec, "2024-05-01", "2024-05-08", "dc", []string{"a=b", "c=d"}, "ho", 10000)

	assert.Equal(t, k1, k2)
	assert.Equal(t, t1, t2)
	assert.NotEmpty(t, k1)

	v1, vt1 := taggedValuesKey("values;", truncateSec, "2024-05-01", "2024-05-08", "dc", []string{"a=b", "c=d"}, "ho", 10000)
	v2, vt2 := taggedValuesKey("values;", truncateSec, "2024-05-01", "2024-05-08", "dc", []string{"a=b", "c=d"}, "ho", 10000)

	assert.Equal(t, v1, v2)
	assert.Equal(t, vt1, vt2)
	assert.NotEmpty(t, v1)
}

func TestHandler_ServeTags(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	h := NewTags(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// Test 1: Get all tags without filters
	srv.AddResponce(
		"SELECT splitByChar('=', Tag1)[1] AS value FROM graphite_tagged  WHERE "+
			"Date >= '"+fromDate+"' AND Date <= '"+untilDate+"' GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("__name__\nenvironment\nproject\nhost\n"),
		})

	// Test 2: Get tags with prefix filter
	srv.AddResponce(
		"SELECT splitByChar('=', Tag1)[1] AS value FROM graphite_tagged  WHERE "+
			"(Tag1 LIKE 'pr%') AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("project\n"),
		})

	// Test 3: Get tags with expr filters
	srv.AddResponce(
		"SELECT splitByChar('=', arrayJoin(Tags))[1] AS value FROM graphite_tagged  WHERE "+
			"(Tag1='environment=production') AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10001",
		&chtest.TestResponse{
			Body: []byte("__name__\nhost\nproject\n"),
		})

	// Test 4: Get tags with multiple expr filters
	srv.AddResponce(
		"SELECT splitByChar('=', arrayJoin(Tags))[1] AS value FROM graphite_tagged  WHERE "+
			"((Tag1='environment=production') AND (has(Tags, 'project=web'))) AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10002",
		&chtest.TestResponse{
			Body: []byte("__name__\nhost\n"),
		})

	// Test 5: Get tags with prefix and expr filters
	srv.AddResponce(
		"SELECT splitByChar('=', arrayJoin(Tags))[1] AS value FROM graphite_tagged  WHERE "+
			"((Tag1='environment=production') AND (arrayJoin(Tags) LIKE 'h%')) AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10001",
		&chtest.TestResponse{
			Body: []byte("host\n"),
		})

	tests := []testStruct{
		{
			request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags", nil),
			wantCode: http.StatusOK,
			want:     `["environment","host","name","project"]`,
		},
		{
			request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags?tagPrefix=pr", nil),
			wantCode: http.StatusOK,
			want:     `["project"]`,
		},
		{
			request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags?expr=environment%3Dproduction", nil),
			wantCode: http.StatusOK,
			want:     `["host","name","project"]`,
		},
		{
			request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags?expr=environment%3Dproduction&expr=project%3Dweb", nil),
			wantCode: http.StatusOK,
			want:     `["host","name"]`,
		},
		{
			request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags?expr=environment%3Dproduction&tagPrefix=h", nil),
			wantCode: http.StatusOK,
			want:     `["host"]`,
		},
	}

	for i, tt := range tests {
		t.Run("Test#"+strconv.Itoa(i), func(t *testing.T) {
			testResponce(t, i, h, &tt, "")
		})
	}
}

func TestHandler_ServeTagsWithCache(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	// Enable cache
	cfg.Common.FindCacheConfig = config.CacheConfig{
		Type:           "mem",
		Size:           8192,
		FindTimeoutSec: 1,
	}

	var err error

	cfg.Common.FindCache, err = config.CreateCache("autocomplete", &cfg.Common.FindCacheConfig)
	if err != nil {
		t.Fatalf("Failed to create find cache: %v", err)
	}

	h := NewTags(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	srv.AddResponce(
		"SELECT splitByChar('=', Tag1)[1] AS value FROM graphite_tagged  WHERE "+
			"Date >= '"+fromDate+"' AND Date <= '"+untilDate+"' GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("__name__\nenvironment\nproject\nhost\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags", nil),
		wantCode: http.StatusOK,
		want:     `["environment","host","name","project"]`,
	}

	// First request - should hit the database
	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(1), srv.Queries())

	// Second request - should hit the cache
	testResponce(t, 1, h, &test, "1")
	assert.Equal(t, uint64(1), srv.Queries()) // No new queries

	// Wait for cache expiration
	time.Sleep(time.Second * 2)

	// Third request - should hit the database again
	testResponce(t, 2, h, &test, "")
	assert.Equal(t, uint64(2), srv.Queries())
}

func TestHandler_ServeValues(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	h := NewValues(cfg)

	now := timeNow()
	until := strconv.FormatInt(now.Unix(), 10)
	from := strconv.FormatInt(now.Add(-time.Minute).Unix(), 10)
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	srv.AddResponce(
		"SELECT substr(arrayFilter(x -> x LIKE 'host=%', Tags)[1], 6) AS value FROM graphite_tagged  WHERE (((Tag1='environment=production') AND (has(Tags, 'project=web'))) AND (arrayExists(x -> x LIKE 'host=%', Tags))) AND "+
			"(Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("host1\nhost2\ndc-host2\ndc-host3\n"),
		})

	tests := []testStruct{
		{
			request: NewRequest("GET", srv.URL+"/tags/autoComplete/values?"+
				"expr=environment%3Dproduction"+"&"+"expr=project%3Dweb"+"&"+"tag=host"+
				"&limit=10000&from="+from+"&until="+until, nil),
			wantCode:    http.StatusOK,
			want:        "[\"host1\",\"host2\",\"dc-host2\",\"dc-host3\"]",
			wantContent: "text/plain; charset=utf-8",
		},
	}

	var queries uint64

	for i, tt := range tests {
		t.Run(tt.request.URL.RawQuery+"#"+strconv.Itoa(i), func(t *testing.T) {
			for i := 0; i < 2; i++ {
				testResponce(t, i, h, &tt, "")
			}

			assert.Equal(t, uint64(2), srv.Queries()-queries)
			queries = srv.Queries()
		})
	}
}

func TestHandler_ServeValuesWithValuePrefix(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// Test with valuePrefix
	srv.AddResponce(
		"SELECT substr(Tag1, 6) AS value FROM graphite_tagged  WHERE "+
			"(Tag1 LIKE 'host=dc-%') AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 100",
		&chtest.TestResponse{
			Body: []byte("dc-host1\ndc-host2\ndc-host3\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&valuePrefix=dc-&limit=100", nil),
		wantCode: http.StatusOK,
		want:     "[\"dc-host1\",\"dc-host2\",\"dc-host3\"]",
	}

	testResponce(t, 0, h, &test, "")
}

func TestHandler_ServeValuesNameTag(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// Test with name tag (which should be converted to __name__)
	srv.AddResponce(
		`SELECT substr(Tag1, 10) AS value FROM graphite_tagged  WHERE `+
			`(Tag1 LIKE '\\_\\_name\\_\\_=metric.%') AND (Date >= '`+fromDate+`' AND Date <= '`+untilDate+`') GROUP BY value ORDER BY value LIMIT 10000`,
		&chtest.TestResponse{
			Body: []byte("metric.cpu.usage\nmetric.memory.used\nmetric.disk.io\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=name&valuePrefix=metric.", nil),
		wantCode: http.StatusOK,
		want:     "[\"metric.cpu.usage\",\"metric.memory.used\",\"metric.disk.io\"]",
	}

	testResponce(t, 0, h, &test, "")
}

func TestHandler_ServeValuesWithCache(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	// Enable cache
	cfg.Common.FindCacheConfig = config.CacheConfig{
		Type:           "mem",
		Size:           8192,
		FindTimeoutSec: 1,
	}

	var err error

	cfg.Common.FindCache, err = config.CreateCache("autocomplete", &cfg.Common.FindCacheConfig)
	if err != nil {
		t.Fatalf("Failed to create find cache: %v", err)
	}

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	srv.AddResponce(
		"SELECT substr(Tag1, 6) AS value FROM graphite_tagged  WHERE "+
			"(Tag1 LIKE 'host=%') AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("host1\nhost2\nhost3\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host", nil),
		wantCode: http.StatusOK,
		want:     "[\"host1\",\"host2\",\"host3\"]",
	}

	// First request - should hit the database
	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(1), srv.Queries())

	// Second request - should hit the cache
	testResponce(t, 1, h, &test, "1")
	assert.Equal(t, uint64(1), srv.Queries()) // No new queries

	// Wait for cache expiration
	time.Sleep(time.Second * 2)

	// Third request - should hit the database again
	testResponce(t, 2, h, &test, "")
	assert.Equal(t, uint64(2), srv.Queries())
}

func TestHandler_ServeValuesWithCacheAndExpr(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	// Enable cache
	cfg.Common.FindCacheConfig = config.CacheConfig{
		Type:           "mem",
		Size:           8192,
		FindTimeoutSec: 1,
	}

	var err error

	cfg.Common.FindCache, err = config.CreateCache("autocomplete", &cfg.Common.FindCacheConfig)
	if err != nil {
		t.Fatalf("Failed to create find cache: %v", err)
	}

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	srv.AddResponce(
		"SELECT substr(arrayFilter(x -> x LIKE 'host=%', Tags)[1], 6) AS value FROM graphite_tagged  WHERE "+
			"((Tag1='environment=production') AND (arrayExists(x -> x LIKE 'host=%', Tags))) AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("prod-host1\nprod-host2\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&expr=environment%3Dproduction", nil),
		wantCode: http.StatusOK,
		want:     "[\"prod-host1\",\"prod-host2\"]",
	}

	// First request - should hit the database
	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(1), srv.Queries())

	// Second request - should hit the cache
	testResponce(t, 1, h, &test, "1")
	assert.Equal(t, uint64(1), srv.Queries()) // No new queries

	// Test with different valuePrefix - should not hit cache
	test2 := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&expr=environment%3Dproduction&valuePrefix=prod-host1", nil),
		wantCode: http.StatusOK,
		want:     "[\"prod-host1\"]",
	}

	srv.AddResponce(
		"SELECT substr(arrayFilter(x -> x LIKE 'host=prod-host1%', Tags)[1], 6) AS value FROM graphite_tagged  WHERE "+
			"((Tag1='environment=production') AND (arrayExists(x -> x LIKE 'host=prod-host1%', Tags))) AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("prod-host1\n"),
		})

	// Should hit the database because valuePrefix is different
	testResponce(t, 2, h, &test2, "")
	assert.Equal(t, uint64(2), srv.Queries())
}

func TestHandler_ServeValuesWithInvalidLimit(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	h := NewValues(cfg)

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&limit=invalid", nil),
		wantCode: http.StatusBadRequest,
		want:     "", // Error response
	}

	testResponce(t, 0, h, &test, "")
}

func TestHandler_ServeValuesWithMultipleExpr(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// Test with multiple expressions and valuePrefix
	srv.AddResponce(
		"SELECT substr(arrayFilter(x -> x LIKE 'host=dc-%', Tags)[1], 6) AS value FROM graphite_tagged  WHERE "+
			"(((Tag1='environment=production') AND (has(Tags, 'project=web'))) AND (arrayExists(x -> x LIKE 'host=dc-%', Tags))) AND "+
			"(Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("dc-host1\ndc-host2\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&expr=environment%3Dproduction&expr=project%3Dweb&valuePrefix=dc-", nil),
		wantCode: http.StatusOK,
		want:     "[\"dc-host1\",\"dc-host2\"]",
	}

	testResponce(t, 0, h, &test, "")
}

func TestHandler_ServeValuesNoCache(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	// Enable cache
	cfg.Common.FindCacheConfig = config.CacheConfig{
		Type:           "mem",
		Size:           8192,
		FindTimeoutSec: 60,
	}

	var err error

	cfg.Common.FindCache, err = config.CreateCache("autocomplete", &cfg.Common.FindCacheConfig)
	if err != nil {
		t.Fatalf("Failed to create find cache: %v", err)
	}

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	srv.AddResponce(
		"SELECT substr(Tag1, 6) AS value FROM graphite_tagged  WHERE "+
			"(Tag1 LIKE 'host=%') AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("host1\nhost2\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&noCache=true", nil),
		wantCode: http.StatusOK,
		want:     "[\"host1\",\"host2\"]",
	}

	// First request with noCache=true - should always hit the database
	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(1), srv.Queries())

	// Second request with noCache=true - should hit the database again
	testResponce(t, 1, h, &test, "")
	assert.Equal(t, uint64(2), srv.Queries()) // Should increase
}

func TestHandler_ServeValuesEmptyResult(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// Test empty result
	srv.AddResponce(
		"SELECT substr(Tag1, 13) AS value FROM graphite_tagged  WHERE "+
			"(Tag1 LIKE 'nonexistent=%') AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte(""), // Empty response
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=nonexistent", nil),
		wantCode: http.StatusOK,
		want:     "null", // Empty array
	}

	testResponce(t, 0, h, &test, "")
}

func TestHandler_ServeTagsWithCostOptimization(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.ClickHouse.TagsCountTable = "tag1_count_per_day"

	h := NewTags(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)
	from := now.AddDate(0, 0, -h.config.ClickHouse.TaggedAutocompleDays).Unix()
	until := now.Unix()

	// Test case: Tags query with multiple expressions should use cost optimization
	// First response: tags count query to get costs
	srv.AddResponce(
		"SELECT Tag1, sum(Count) as cnt FROM tag1_count_per_day WHERE "+
			"((Tag1='environment=production') OR (Tag1='project=web')) AND "+
			"(Date >= '"+date.FromTimestampToDaysFormat(from)+"' AND Date <= '"+date.UntilTimestampToDaysFormat(until)+"') GROUP BY Tag1 FORMAT TabSeparatedRaw",
		&chtest.TestResponse{
			Body: []byte("environment=production\t10000\nproject=web\t500\n"),
		})

	// Second response: main tags query (should be ordered based on costs)
	srv.AddResponce(
		"SELECT splitByChar('=', arrayJoin(Tags))[1] AS value FROM graphite_tagged  WHERE "+
			"((Tag1='project=web') AND (has(Tags, 'environment=production'))) AND "+ // Lower cost term first
			"(Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10002",
		&chtest.TestResponse{
			Body: []byte("__name__\nhost\nregion\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags?expr=environment%3Dproduction&expr=project%3Dweb", nil),
		wantCode: http.StatusOK,
		want:     `["host","name","region"]`,
	}

	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(2), srv.Queries()) // Should have 2 queries: cost query + main query
}

func TestHandler_ServeValuesWithCostOptimization(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.ClickHouse.TagsCountTable = "tag1_count_per_day"

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)
	from := now.AddDate(0, 0, -h.config.ClickHouse.TaggedAutocompleDays).Unix()
	until := now.Unix()

	// First response: tags count query for cost optimization
	srv.AddResponce(
		"SELECT Tag1, sum(Count) as cnt FROM tag1_count_per_day WHERE "+
			"((Tag1='environment=production') OR (Tag1='datacenter=us-east')) AND "+
			"(Date >= '"+date.FromTimestampToDaysFormat(from)+"' AND Date <= '"+date.UntilTimestampToDaysFormat(until)+"') GROUP BY Tag1 FORMAT TabSeparatedRaw",
		&chtest.TestResponse{
			Body: []byte("environment=production\t5000\ndatacenter=us-east\t100\n"),
		})

	// Second response: values query (should use optimized order)
	srv.AddResponce(
		"SELECT substr(arrayFilter(x -> x LIKE 'host=%', Tags)[1], 6) AS value FROM graphite_tagged  WHERE "+
			"(((Tag1='datacenter=us-east') AND (has(Tags, 'environment=production'))) AND "+ // Lower cost first
			"(arrayExists(x -> x LIKE 'host=%', Tags))) AND "+
			"(Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("host1\nhost2\nhost3\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&expr=environment%3Dproduction&expr=datacenter%3Dus-east", nil),
		wantCode: http.StatusOK,
		want:     "[\"host1\",\"host2\",\"host3\"]",
	}

	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(2), srv.Queries())
}

func TestHandler_ServeTagsWithWildcardExpressions(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.ClickHouse.TagsCountTable = "tag1_count_per_day"

	h := NewTags(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// Test with wildcard expressions (should not query tags count table)
	srv.AddResponce(
		"SELECT splitByChar('=', arrayJoin(Tags))[1] AS value FROM graphite_tagged  WHERE "+
			"(Tag1 LIKE 'environment=prod%') AND (Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10001",
		&chtest.TestResponse{
			Body: []byte("__name__\nhost\nproject\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags?expr=environment%3Dprod*", nil),
		wantCode: http.StatusOK,
		want:     `["host","name","project"]`,
	}

	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(1), srv.Queries()) // Only 1 query since wildcards skip cost optimization
}

func TestHandler_ServeValuesWithNoEqualityTerms(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.ClickHouse.TagsCountTable = "tag1_count_per_day"

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// Test with != operator (should not use tags count table)
	srv.AddResponce(
		"SELECT substr(arrayFilter(x -> x LIKE 'host=%', Tags)[1], 6) AS value FROM graphite_tagged  WHERE "+
			"((NOT arrayExists((x) -> x='environment=development', Tags)) AND (arrayExists(x -> x LIKE 'host=%', Tags))) AND "+
			"(Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("host1\nhost2\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&expr=environment%21%3Ddevelopment", nil),
		wantCode: http.StatusOK,
		want:     "[\"host1\",\"host2\"]",
	}

	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(1), srv.Queries()) // Only 1 query since no equality terms
}

func TestHandler_ServeTagsWithHighCostTags(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.ClickHouse.TagsCountTable = "tag1_count_per_day"

	h := NewTags(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)
	from := now.AddDate(0, 0, -h.config.ClickHouse.TaggedAutocompleDays).Unix()
	until := now.Unix()

	// Test with high cardinality tags - tags should be reordered based on cost
	srv.AddResponce(
		"SELECT Tag1, sum(Count) as cnt FROM tag1_count_per_day WHERE "+
			"(((Tag1='__name__=high.cost.metric') OR (Tag1='environment=production')) OR (Tag1='dc=west')) AND "+
			"(Date >= '"+date.FromTimestampToDaysFormat(from)+"' AND Date <= '"+date.UntilTimestampToDaysFormat(until)+"') GROUP BY Tag1 FORMAT TabSeparatedRaw",
		&chtest.TestResponse{
			Body: []byte("__name__=high.cost.metric\t1000000\nenvironment=production\t10000\ndc=west\t50\n"),
		})

	// Query should use lowest cost tag first (dc=west)
	srv.AddResponce(
		"SELECT splitByChar('=', arrayJoin(Tags))[1] AS value FROM graphite_tagged  WHERE "+
			"(((Tag1='dc=west') AND (has(Tags, 'environment=production'))) AND (has(Tags, '__name__=high.cost.metric'))) AND "+
			"(Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10003",
		&chtest.TestResponse{
			Body: []byte("host\nproject\nregion\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/tags?expr=name%3Dhigh.cost.metric&expr=environment%3Dproduction&expr=dc%3Dwest", nil),
		wantCode: http.StatusOK,
		want:     `["host","project","region"]`,
	}

	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(2), srv.Queries())
}

func TestHandler_ServeValuesWithMixedOperators(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.ClickHouse.TagsCountTable = "tag1_count_per_day"

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)
	from := now.AddDate(0, 0, -h.config.ClickHouse.TaggedAutocompleDays).Unix()
	until := now.Unix()

	// Test with mixed operators (only equality operators should be in cost query)
	srv.AddResponce(
		"SELECT Tag1, sum(Count) as cnt FROM tag1_count_per_day WHERE "+
			"((Tag1='environment=production') OR (Tag1='project=api')) AND "+
			"(Date >= '"+date.FromTimestampToDaysFormat(from)+"' AND Date <= '"+date.UntilTimestampToDaysFormat(until)+"') GROUP BY Tag1 FORMAT TabSeparatedRaw",
		&chtest.TestResponse{
			Body: []byte("environment=production\t8000\nproject=api\t200\n"),
		})

	// Main query should include != operator but order by cost
	srv.AddResponce(
		"SELECT substr(arrayFilter(x -> x LIKE 'host=%', Tags)[1], 6) AS value FROM graphite_tagged  WHERE "+
			"((((Tag1='project=api') AND (has(Tags, 'environment=production'))) AND (NOT arrayExists((x) -> x='dc=east', Tags))) AND "+
			"(arrayExists(x -> x LIKE 'host=%', Tags))) AND "+
			"(Date >= '"+fromDate+"' AND Date <= '"+untilDate+"') GROUP BY value ORDER BY value LIMIT 10000",
		&chtest.TestResponse{
			Body: []byte("host1\nhost2\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=host&expr=environment%3Dproduction&expr=project%3Dapi&expr=dc%21%3Deast", nil),
		wantCode: http.StatusOK,
		want:     "[\"host1\",\"host2\"]",
	}

	testResponce(t, 0, h, &test, "")
	assert.Equal(t, uint64(2), srv.Queries()) // Cost query only for equality terms
}

func TestAutocompleteValuesSkipBlacklisted(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	metrics.DisableMetrics()

	srv := chtest.NewTestServer()
	defer srv.Close()

	cfg, _ := config.DefaultConfig()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	cfg.Common.Blacklist = []*regexp.Regexp{regexp.MustCompile(`^secret\.`)}

	h := NewValues(cfg)

	now := timeNow()
	fromDate, untilDate := dateString(h.config.ClickHouse.TaggedAutocompleDays, now)

	// tag=name is rewritten to __name__, its values are metric paths
	srv.AddResponce(
		`SELECT substr(Tag1, 10) AS value FROM graphite_tagged  WHERE `+
			`(Tag1 LIKE '\\_\\_name\\_\\_=%') AND (Date >= '`+fromDate+`' AND Date <= '`+untilDate+`') GROUP BY value ORDER BY value LIMIT 10000`,
		&chtest.TestResponse{
			Body: []byte("secret.cpu\npublic.cpu\na.secret.b\n"),
		})

	test := testStruct{
		request:  NewRequest("GET", srv.URL+"/tags/autoComplete/values?tag=name&limit=10000", nil),
		wantCode: http.StatusOK,
		want:     `["public.cpu","a.secret.b"]`,
	}

	testResponce(t, 0, h, &test, "")
}

// TestAutocompleteSanitizesClickHouseErrors proves the tags and values
// endpoints do not echo the ClickHouse error body when the tags-cost lookup
// (requestExpr) fails: the answer is the sanitized clickhouse.HandleError one.
func TestAutocompleteSanitizesClickHouseErrors(t *testing.T) {
	timeNow = func() time.Time {
		return time.Unix(1669714247, 0)
	}

	t.Cleanup(func() {
		timeNow = time.Now
	})

	metrics.DisableMetrics()

	const chBody = "Code: 60. DB::Exception: Table default.graphite_tagged doesn't exist (UNKNOWN_TABLE)"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(chBody))
	}))
	defer srv.Close()

	cfg, err := config.DefaultConfig()
	if err != nil {
		t.Fatalf("failed to create default config: %v", err)
	}

	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.TaggedTable = "graphite_tagged"
	// with a tags-cost table, two equality terms make requestExpr query
	// ClickHouse before the main query, so its error takes the leak path
	cfg.ClickHouse.TagsCountTable = "tag1_count_per_day"

	tests := []struct {
		name string
		h    *Handler
		url  string
	}{
		{
			name: "tags",
			h:    NewTags(cfg),
			url:  "/tags/autoComplete/tags?expr=environment%3Dproduction&expr=project%3Dweb",
		},
		{
			name: "values",
			h:    NewValues(cfg),
			url:  "/tags/autoComplete/values?tag=host&expr=environment%3Dproduction&expr=project%3Dweb",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tt.h.ServeHTTP(w, NewRequest("GET", srv.URL+tt.url, nil))

			body := w.Body.String()
			assert.NotContains(t, body, "DB::Exception")
			assert.NotContains(t, body, "doesn't exist")
			// a missing default table maps to 503 "Storage default tables damaged"
			assert.Equal(t, http.StatusServiceUnavailable, w.Code)
			assert.Contains(t, body, "Storage default tables damaged")
		})
	}
}
