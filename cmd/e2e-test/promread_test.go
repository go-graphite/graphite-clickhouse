package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
)

func testSeries(name string, samples ...prompb.Sample) *prompb.TimeSeries {
	return &prompb.TimeSeries{
		Labels:  []prompb.Label{{Name: "__name__", Value: name}},
		Samples: samples,
	}
}

func testExpected(name string, points ...Point) PromReadSeries {
	return PromReadSeries{Labels: map[string]string{"__name__": name}, Points: points}
}

func TestCompareReadResult(t *testing.T) {
	tests := []struct {
		name     string
		expected []PromReadSeries
		actual   []*prompb.TimeSeries
		wantErrs []string // substrings, one per expected error line
	}{
		{
			name: "match any order",
			expected: []PromReadSeries{
				testExpected("a", Point{Value: 1, time: 10}),
				testExpected("b", Point{Value: 2, time: 20}),
			},
			actual: []*prompb.TimeSeries{
				testSeries("b", prompb.Sample{Value: 2, Timestamp: 20000}),
				testSeries("a", prompb.Sample{Value: 1, Timestamp: 10000}),
			},
		},
		{
			name:     "missing series",
			expected: []PromReadSeries{testExpected("a", Point{Value: 1, time: 10})},
			wantErrs: []string{"- TRY[t] "},
		},
		{
			name:     "extra series",
			actual:   []*prompb.TimeSeries{testSeries("a", prompb.Sample{Value: 1, Timestamp: 10000})},
			wantErrs: []string{"+ TRY[t] "},
		},
		{
			name:     "value mismatch",
			expected: []PromReadSeries{testExpected("a", Point{Value: 1, time: 10})},
			actual:   []*prompb.TimeSeries{testSeries("a", prompb.Sample{Value: 2, Timestamp: 10000})},
			wantErrs: []string{"mismatch samples"},
		},
		{
			name:     "timestamp mismatch",
			expected: []PromReadSeries{testExpected("a", Point{Value: 1, time: 10})},
			actual:   []*prompb.TimeSeries{testSeries("a", prompb.Sample{Value: 1, Timestamp: 11000})},
			wantErrs: []string{"mismatch samples"},
		},
		{
			name: "count mismatch",
			expected: []PromReadSeries{testExpected("a",
				Point{Value: 1, time: 10}, Point{Value: 1, time: 20})},
			actual:   []*prompb.TimeSeries{testSeries("a", prompb.Sample{Value: 1, Timestamp: 10000})},
			wantErrs: []string{"mismatch samples"},
		},
		{
			name:     "duplicate series",
			expected: []PromReadSeries{testExpected("a", Point{Value: 1, time: 10})},
			actual: []*prompb.TimeSeries{
				testSeries("a", prompb.Sample{Value: 1, Timestamp: 10000}),
				testSeries("a", prompb.Sample{Value: 1, Timestamp: 10000}),
			},
			wantErrs: []string{"duplicate series"},
		},
		{
			name:     "label mismatch",
			expected: []PromReadSeries{testExpected("a", Point{Value: 1, time: 10})},
			actual:   []*prompb.TimeSeries{testSeries("b", prompb.Sample{Value: 1, Timestamp: 10000})},
			wantErrs: []string{"+ TRY[t] ", "- TRY[t] "},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errs := compareReadResult("t", tt.expected, tt.actual)
			if len(errs) != len(tt.wantErrs) {
				t.Fatalf("got %d errors %q, want %d", len(errs), errs, len(tt.wantErrs))
			}

			for _, want := range tt.wantErrs {
				found := false

				for _, e := range errs {
					if strings.Contains(e, want) {
						found = true
					}
				}

				if !found {
					t.Errorf("no error containing %q in %q", want, errs)
				}
			}
		})
	}
}

func TestLoopbackAddr(t *testing.T) {
	tests := map[string]string{
		"0.0.0.0:9090":   "127.0.0.1:9090",
		":9090":          "127.0.0.1:9090",
		"[::]:9090":      "127.0.0.1:9090",
		"127.0.0.1:1":    "127.0.0.1:1",
		"host:1":         "host:1",
		"nocolon":        "nocolon",
		"192.168.1.1:80": "192.168.1.1:80",
	}

	for in, want := range tests {
		if got := loopbackAddr(in); got != want {
			t.Errorf("loopbackAddr(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPromReadCheckRequest(t *testing.T) {
	tests := []struct {
		typ     string
		want    prompb.LabelMatcher_Type
		wantErr bool
	}{
		{"", prompb.LabelMatcher_EQ, false},
		{"=", prompb.LabelMatcher_EQ, false},
		{"!=", prompb.LabelMatcher_NEQ, false},
		{"=~", prompb.LabelMatcher_RE, false},
		{"!~", prompb.LabelMatcher_NRE, false},
		{"<>", 0, true},
	}

	for _, tt := range tests {
		t.Run("type "+tt.typ, func(t *testing.T) {
			c := &PromReadCheck{
				Matchers: []PromMatcher{{Name: "n", Value: "v", Type: tt.typ}},
				from:     100,
				until:    200,
			}

			req, err := c.request()
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			q := req.Queries[0]
			if q.StartTimestampMs != 100000 || q.EndTimestampMs != 200000 {
				t.Errorf("timestamps = %d..%d", q.StartTimestampMs, q.EndTimestampMs)
			}

			if len(q.Matchers) != 1 || q.Matchers[0].Type != tt.want ||
				q.Matchers[0].Name != "n" || q.Matchers[0].Value != "v" {
				t.Errorf("matchers = %+v, want type %v", q.Matchers, tt.want)
			}
		})
	}
}

func TestEventually(t *testing.T) {
	t.Run("passes", func(t *testing.T) {
		calls := 0

		errs := eventually(time.Second, time.Millisecond, func() []string {
			calls++
			if calls < 3 {
				return []string{"not yet"}
			}

			return nil
		})
		if errs != nil || calls != 3 {
			t.Errorf("errs=%v calls=%d, want nil and 3", errs, calls)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		calls := 0

		errs := eventually(20*time.Millisecond, time.Millisecond, func() []string {
			calls++

			return []string{"fail"}
		})
		if len(errs) != 1 || errs[0] != "fail" || calls < 2 {
			t.Errorf("errs=%v calls=%d", errs, calls)
		}
	})
}

func newReadServer(t *testing.T, status int, resp *prompb.ReadResponse, gotReq *prompb.ReadRequest) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != http.StatusOK {
			http.Error(w, "boom", status)
			return
		}

		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}

		dec, err := snappy.Decode(nil, raw)
		if err != nil {
			t.Error(err)
			return
		}

		if gotReq != nil {
			if err = proto.Unmarshal(dec, gotReq); err != nil {
				t.Error(err)
				return
			}
		}

		out, err := proto.Marshal(resp)
		if err != nil {
			t.Error(err)
			return
		}

		_, _ = w.Write(snappy.Encode(nil, out))
	}))
	t.Cleanup(srv.Close)

	return strings.TrimPrefix(srv.URL, "http://")
}

func TestPromReadAndVerify(t *testing.T) {
	resp := &prompb.ReadResponse{Results: []*prompb.QueryResult{{
		Timeseries: []*prompb.TimeSeries{testSeries("a", prompb.Sample{Value: 1, Timestamp: 10000})},
	}}}

	check := &PromReadCheck{
		Name:     "c",
		Matchers: []PromMatcher{{Name: "__name__", Value: "a"}},
		Result:   []PromReadSeries{testExpected("a", Point{Value: 1, time: 10})},
		from:     5,
		until:    15,
	}

	t.Run("ok", func(t *testing.T) {
		var got prompb.ReadRequest

		addr := newReadServer(t, http.StatusOK, resp, &got)
		if errs := verifyPromRead(addr, check); len(errs) != 0 {
			t.Fatalf("unexpected errors: %q", errs)
		}

		if len(got.Queries) != 1 || got.Queries[0].StartTimestampMs != 5000 || got.Queries[0].EndTimestampMs != 15000 {
			t.Errorf("server saw %+v", got)
		}
	})

	t.Run("mismatch", func(t *testing.T) {
		bad := *check
		bad.Result = []PromReadSeries{testExpected("a", Point{Value: 9, time: 10})}

		addr := newReadServer(t, http.StatusOK, resp, nil)
		if errs := verifyPromRead(addr, &bad); len(errs) != 1 {
			t.Fatalf("want 1 error, got %q", errs)
		}
	})

	t.Run("wrong result count", func(t *testing.T) {
		addr := newReadServer(t, http.StatusOK, &prompb.ReadResponse{}, nil)
		if errs := verifyPromRead(addr, check); len(errs) != 1 || !strings.Contains(errs[0], "want 1 query result") {
			t.Fatalf("errs = %q", errs)
		}
	})

	t.Run("bad matcher", func(t *testing.T) {
		bad := &PromReadCheck{Name: "c", Matchers: []PromMatcher{{Type: "??"}}}
		if errs := verifyPromRead("127.0.0.1:1", bad); len(errs) != 1 || !strings.Contains(errs[0], "unknown matcher type") {
			t.Fatalf("errs = %q", errs)
		}
	})

	t.Run("non-200", func(t *testing.T) {
		addr := newReadServer(t, http.StatusInternalServerError, nil, nil)

		_, err := promRead(addr, &prompb.ReadRequest{})
		if err == nil || !strings.Contains(err.Error(), "500") {
			t.Fatalf("err = %v, want status 500", err)
		}

		errs := verifyPromRead(addr, check)
		if len(errs) != 1 || !strings.Contains(errs[0], "500") {
			t.Fatalf("errs = %q", errs)
		}
	})

	t.Run("connection refused", func(t *testing.T) {
		_, err := promRead("127.0.0.1:1", &prompb.ReadRequest{})
		if err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("err = %v", err)
		}
	})
}
