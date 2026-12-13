package main

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
)

// PromMatcher is one label matcher of a remote_read query. Type is one of
// "=", "!=", "=~", "!~" (default "=").
type PromMatcher struct {
	Name  string `toml:"name"`
	Value string `toml:"value"`
	Type  string `toml:"type"`
}

// PromReadSeries is one expected series of a remote_read check: its exact
// label set and every sample in [from, until], in time order.
type PromReadSeries struct {
	Labels map[string]string `toml:"labels"`
	Points []Point           `toml:"points"`
}

// PromReadCheck sends a prompb.ReadRequest straight to graphite-clickhouse's
// remote_read endpoint (no Prometheus server in between) and compares the
// raw samples with Result. It covers what an instant PromQL query cannot:
// older samples and the exact series and sample sets the protocol returns.
type PromReadCheck struct {
	Name     string           `toml:"name"`
	Matchers []PromMatcher    `toml:"matchers"`
	From     string           `toml:"from"`  // rnow syntax
	Until    string           `toml:"until"` // rnow syntax
	Result   []PromReadSeries `toml:"result"`

	from  int64 `toml:"-"`
	until int64 `toml:"-"`
}

var promMatcherTypes = map[string]prompb.LabelMatcher_Type{
	"":   prompb.LabelMatcher_EQ,
	"=":  prompb.LabelMatcher_EQ,
	"!=": prompb.LabelMatcher_NEQ,
	"=~": prompb.LabelMatcher_RE,
	"!~": prompb.LabelMatcher_NRE,
}

func (c *PromReadCheck) request() (*prompb.ReadRequest, error) {
	q := &prompb.Query{
		StartTimestampMs: c.from * 1000,
		EndTimestampMs:   c.until * 1000,
	}

	for _, m := range c.Matchers {
		t, ok := promMatcherTypes[m.Type]
		if !ok {
			return nil, fmt.Errorf("unknown matcher type %q", m.Type)
		}

		q.Matchers = append(q.Matchers, &prompb.LabelMatcher{Type: t, Name: m.Name, Value: m.Value})
	}

	return &prompb.ReadRequest{Queries: []*prompb.Query{q}}, nil
}

// promRead posts req to http://<addr>/api/v1/read and returns the decoded
// response.
func promRead(addr string, req *prompb.ReadRequest) (*prompb.ReadResponse, error) {
	body, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}

	httpReq, err := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/read", bytes.NewReader(snappy.Encode(nil, body)))
	if err != nil {
		return nil, err
	}

	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	httpReq.Header.Set("Content-Encoding", "snappy")
	httpReq.Header.Set("X-Prometheus-Remote-Read-Version", "0.1.0")

	client := &http.Client{Timeout: 30 * time.Second}

	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, err
	}

	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", resp.Status, bytes.TrimRight(raw, "\n"))
	}

	decoded, err := snappy.Decode(nil, raw)
	if err != nil {
		return nil, fmt.Errorf("snappy decode: %w", err)
	}

	var out prompb.ReadResponse
	if err := proto.Unmarshal(decoded, &out); err != nil {
		return nil, fmt.Errorf("unmarshal ReadResponse: %w", err)
	}

	return &out, nil
}

// promSeriesString renders a series as `{a="b", c="d"} [t=v ...]`, labels
// sorted, so expected and actual series compare as strings.
func promSeriesString(labels map[string]string, samples []prompb.Sample) (key, points string) {
	names := make([]string, 0, len(labels))
	for k := range labels {
		names = append(names, k)
	}

	sort.Strings(names)

	var b strings.Builder

	b.WriteByte('{')

	for i, k := range names {
		if i > 0 {
			b.WriteString(", ")
		}

		fmt.Fprintf(&b, "%s=%q", k, labels[k])
	}

	b.WriteByte('}')

	ps := make([]string, 0, len(samples))
	for _, s := range samples {
		ps = append(ps, fmt.Sprintf("%d=%g", s.Timestamp/1000, s.Value))
	}

	return b.String(), "[" + strings.Join(ps, " ") + "]"
}

func samplesEqual(a, b []prompb.Sample) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if a[i].Timestamp != b[i].Timestamp || math.Abs(a[i].Value-b[i].Value) > 1e-9 {
			return false
		}
	}

	return true
}

// compareReadResult compares a remote_read QueryResult with the expected
// series (order-independent), returning one line per difference.
func compareReadResult(name string, expected []PromReadSeries, actual []*prompb.TimeSeries) []string {
	type series struct {
		points  string
		samples []prompb.Sample
	}

	want := make(map[string]series, len(expected))

	for _, e := range expected {
		samples := make([]prompb.Sample, 0, len(e.Points))
		for _, p := range e.Points {
			samples = append(samples, prompb.Sample{Timestamp: p.time * 1000, Value: p.Value})
		}

		key, points := promSeriesString(e.Labels, samples)
		want[key] = series{points: points, samples: samples}
	}

	var errs []string

	seen := make(map[string]bool, len(actual))

	for _, ts := range actual {
		labels := make(map[string]string, len(ts.Labels))
		for _, l := range ts.Labels {
			labels[l.Name] = l.Value
		}

		key, points := promSeriesString(labels, ts.Samples)
		if seen[key] {
			errs = append(errs, fmt.Sprintf("TRY[%s] duplicate series %s", name, key))
			continue
		}

		seen[key] = true

		w, ok := want[key]
		if !ok {
			errs = append(errs, fmt.Sprintf("+ TRY[%s] %s %s", name, key, points))
			continue
		}

		if !samplesEqual(w.samples, ts.Samples) {
			errs = append(errs, fmt.Sprintf("TRY[%s] %s: mismatch samples, want %s, got %s", name, key, w.points, points))
		}
	}

	for key, w := range want {
		if !seen[key] {
			errs = append(errs, fmt.Sprintf("- TRY[%s] %s %s", name, key, w.points))
		}
	}

	sort.Strings(errs)

	return errs
}

// verifyPromRead runs check against graphite-clickhouse's remote_read
// endpoint at addr and compares the result.
func verifyPromRead(addr string, check *PromReadCheck) []string {
	req, err := check.request()
	if err != nil {
		return []string{fmt.Sprintf("TRY[%s] %s", check.Name, err.Error())}
	}

	resp, err := promRead(addr, req)
	if err != nil {
		return []string{fmt.Sprintf("TRY[%s] remote_read %s: %s", check.Name, addr, err.Error())}
	}

	if len(resp.Results) != 1 {
		return []string{fmt.Sprintf("TRY[%s] want 1 query result, got %d", check.Name, len(resp.Results))}
	}

	return compareReadResult(check.Name, check.Result, resp.Results[0].Timeseries)
}

// eventually retries check until it returns no errors or timeout passes,
// then returns the last errors. carbon-clickhouse uploads asynchronously, so
// a fixed sleep after writing is either slow or flaky.
func eventually(timeout, interval time.Duration, check func() []string) []string {
	deadline := time.Now().Add(timeout)

	for {
		errs := check()
		if len(errs) == 0 || time.Now().After(deadline) {
			return errs
		}

		time.Sleep(interval)
	}
}

// loopbackAddr turns a wildcard listen address (0.0.0.0:port, :port) into a
// dialable 127.0.0.1:port.
func loopbackAddr(addr string) string {
	i := strings.LastIndexByte(addr, ':')
	if i < 0 {
		return addr
	}

	host := addr[:i]
	if host == "" || host == "0.0.0.0" || host == "[::]" {
		return "127.0.0.1" + addr[i:]
	}

	return addr
}
