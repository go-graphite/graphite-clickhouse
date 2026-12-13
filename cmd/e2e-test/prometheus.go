package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"text/template"
	"time"
)

const PromDefaultImage = "docker.io/prom/prometheus:v3.16.0"

// promReadyTimeout bounds how long we wait for the Prometheus container to
// answer /-/ready. The first run may still pull the image.
const promReadyTimeout = 120 * time.Second

var PromContainerName = "prometheus-gch-test"

// promCheckTimeout bounds how long a prom check (through Prometheus or
// straight remote_read) is retried before it counts as failed: the data
// written via remote_write reaches ClickHouse asynchronously.
const promCheckTimeout = 30 * time.Second

// PromSample is one expected sample of a prom check: the exact label set of
// the series and the expected value.
type PromSample struct {
	Labels map[string]string `toml:"labels"`
	Value  float64           `toml:"value"`
}

// PromQueryCheck queries a running Prometheus server (instant query) and
// compares the vector result with Result, order-independent, values within
// 1e-9.
type PromQueryCheck struct {
	Name   string       `toml:"name"`
	Query  string       `toml:"query"`
	Time   string       `toml:"time"` // rnow syntax
	Result []PromSample `toml:"result"`

	time int64 `toml:"-"`
}

type PrometheusServer struct {
	Image    string `toml:"image"`
	Template string `toml:"template"`

	address   string `toml:"-"` // published 127.0.0.1:port
	storeDir  string `toml:"-"`
	container string `toml:"-"`
}

func (p *PrometheusServer) imageRef() string {
	if p.Image == "" {
		return PromDefaultImage
	}

	return p.Image
}

// Start renders the prometheus.yml template (params GCH_HOST, PROM_PORT) into
// a temp dir, mounts it read-only into the container and starts it with
// graphite-ch-e2e=1 on DockerNetwork, publishing 127.0.0.1:<free>:9090.
// gchPromAddr is the graphite-clickhouse [prometheus] listen address
// (0.0.0.0:<port>); the template reaches it through the host gateway name
// that the container CLI provides (docker: host.docker.internal via
// --add-host host-gateway, rootless podman: host.containers.internal).
func (p *PrometheusServer) Start(testDir, gchPromAddr string) error {
	if len(p.Template) == 0 {
		return fmt.Errorf("prometheus config template not set")
	}

	var err error

	p.storeDir, err = os.MkdirTemp("", "prometheus")
	if err != nil {
		return err
	}

	p.address, err = getFreeTCPPort("")
	if err != nil {
		p.Cleanup()
		return err
	}

	p.container = PromContainerName

	// a stale container from an interrupted run must not block the new one
	if exist, _ := containerExist(p.container); exist {
		containerRemove(p.container)
	}

	name := filepath.Base(p.Template)

	tmpl, err := template.New(name).ParseFiles(path.Join(testDir, p.Template))
	if err != nil {
		p.Cleanup()
		return err
	}

	gchHost := "host.docker.internal"
	if filepath.Base(DockerBinary) == "podman" {
		gchHost = "host.containers.internal"
	}

	promPort := gchPromAddr
	if i := strings.LastIndexByte(promPort, ':'); i >= 0 {
		promPort = promPort[i+1:]
	}

	param := struct {
		GCH_HOST  string
		PROM_PORT string
	}{
		GCH_HOST:  gchHost,
		PROM_PORT: promPort,
	}

	configFile := path.Join(p.storeDir, "prometheus.yml")

	f, err := os.OpenFile(configFile, os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		p.Cleanup()
		return err
	}

	if err = tmpl.ExecuteTemplate(f, name, param); err != nil {
		f.Close()
		p.Cleanup()

		return err
	}

	if err = f.Close(); err != nil {
		p.Cleanup()
		return err
	}

	promStart := []string{"run", "-d",
		"--name", p.container,
		"--label", "graphite-ch-e2e=1",
		"-p", p.address + ":9090",
		"-v", configFile + ":/etc/prometheus/prometheus.yml:ro",
		"--network", DockerNetwork,
	}

	if filepath.Base(DockerBinary) != "podman" {
		// podman resolves host.containers.internal on its own; docker needs
		// the host-gateway alias for the host names the template uses
		promStart = append(promStart, "--add-host", "host.docker.internal:host-gateway")
	}

	promStart = append(promStart, p.imageRef())

	cmd := exec.Command(DockerBinary, promStart...)

	out, err := cmd.CombinedOutput()
	if err != nil {
		p.Stop(true)

		return fmt.Errorf("%s: %s", err.Error(), strings.TrimRight(string(out), "\n"))
	}

	return nil
}

// WaitReady polls /-/ready until the server answers or promReadyTimeout
// passes. On timeout the last container log lines are attached to the error.
func (p *PrometheusServer) WaitReady() error {
	deadline := time.Now().Add(promReadyTimeout)

	client := &http.Client{Timeout: 2 * time.Second}

	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + p.address + "/-/ready")
		if err == nil {
			resp.Body.Close()

			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}

		time.Sleep(500 * time.Millisecond)
	}

	logs := ""
	if out, err := cmdExec(DockerBinary, "logs", "--tail", "50", p.container); err == nil {
		logs = out
	}

	return fmt.Errorf("prometheus is not ready after %s: %s", promReadyTimeout, logs)
}

func (p *PrometheusServer) Stop(delete bool) (string, error) {
	if len(p.container) == 0 {
		return "", nil
	}

	chStop := []string{"stop", p.container}

	cmd := exec.Command(DockerBinary, chStop...)
	out, err := cmd.CombinedOutput()

	if err == nil && delete {
		return p.Delete()
	}

	return string(out), err
}

func (p *PrometheusServer) Delete() (string, error) {
	if len(p.container) == 0 {
		return "", nil
	}

	chDel := []string{"rm", "-f", p.container}

	cmd := exec.Command(DockerBinary, chDel...)
	out, err := cmd.CombinedOutput()

	if err == nil {
		p.container = ""
	}

	p.Cleanup()

	return string(out), err
}

func (p *PrometheusServer) Cleanup() {
	if p.storeDir != "" {
		if !keepLogs {
			os.RemoveAll(p.storeDir)
		}

		p.storeDir = ""
	}
}

func (p *PrometheusServer) URL() string {
	return "http://" + p.address
}

type promQueryResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`

	Data struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// promSampleKey makes samples comparable regardless of the order the server
// returns them in: label set first, value second.
func promSampleKey(s PromSample) string {
	b, _ := json.Marshal(s.Labels) // encoding/json sorts map keys

	return string(b) + "|" + strconv.FormatFloat(s.Value, 'g', -1, 64)
}

func sortPromSamples(samples []PromSample) {
	sort.Slice(samples, func(i, j int) bool {
		return promSampleKey(samples[i]) < promSampleKey(samples[j])
	})
}

// verifyPromQuery runs an instant query against addr and compares the vector
// result with check.Result (order-independent, values within 1e-9).
func verifyPromQuery(addr string, check *PromQueryCheck) []string {
	var errors []string

	httpClient := http.Client{Timeout: 30 * time.Second}

	queryURL := addr + "/api/v1/query?query=" + url.QueryEscape(check.Query)
	if check.time > 0 {
		queryURL += "&time=" + strconv.FormatInt(check.time, 10)
	}

	resp, err := httpClient.Get(queryURL)
	if err != nil {
		return append(errors, fmt.Sprintf("TRY[%s] %s: %s", check.Name, queryURL, err.Error()))
	}

	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return append(errors, fmt.Sprintf("TRY[%s] %s: %s", check.Name, queryURL, err.Error()))
	}

	if resp.StatusCode != http.StatusOK {
		return append(errors, fmt.Sprintf("TRY[%s] %s: %s: %s", check.Name, queryURL, resp.Status, strings.TrimRight(string(body), "\n")))
	}

	var parsed promQueryResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return append(errors, fmt.Sprintf("TRY[%s] %s: bad json: %s", check.Name, queryURL, err.Error()))
	}

	if parsed.Status != "success" {
		return append(errors, fmt.Sprintf("TRY[%s] %s: %s %s: %s", check.Name, queryURL, parsed.Status, parsed.ErrorType, parsed.Error))
	}

	if parsed.Data.ResultType != "vector" {
		return append(errors, fmt.Sprintf("TRY[%s] %s: want vector result, got %q", check.Name, queryURL, parsed.Data.ResultType))
	}

	actual := make([]PromSample, 0, len(parsed.Data.Result))

	for i, r := range parsed.Data.Result {
		if len(r.Value) != 2 {
			return append(errors, fmt.Sprintf("TRY[%s] %s: sample %d: want [timestamp, value], got %v", check.Name, queryURL, i, r.Value))
		}

		valueStr, ok := r.Value[1].(string)
		if !ok {
			return append(errors, fmt.Sprintf("TRY[%s] %s: sample %d: value is not a string: %v", check.Name, queryURL, i, r.Value[1]))
		}

		value, err := strconv.ParseFloat(valueStr, 64)
		if err != nil {
			return append(errors, fmt.Sprintf("TRY[%s] %s: sample %d: bad value %q: %s", check.Name, queryURL, i, valueStr, err.Error()))
		}

		actual = append(actual, PromSample{Labels: r.Metric, Value: value})
	}

	// the query result order is unspecified; compare sorted lists
	expected := append([]PromSample(nil), check.Result...)
	sortPromSamples(expected)
	sortPromSamples(actual)

	maxLen := len(expected)
	if len(actual) > maxLen {
		maxLen = len(actual)
	}

	for i := 0; i < maxLen; i++ {
		switch {
		case i >= len(actual):
			errors = append(errors, fmt.Sprintf("- TRY[%s] %s [%d] = %+v", check.Name, queryURL, i, expected[i]))
		case i >= len(expected):
			errors = append(errors, fmt.Sprintf("+ TRY[%s] %s [%d] = %+v", check.Name, queryURL, i, actual[i]))
		default:
			if promSampleKey(expected[i]) != promSampleKey(actual[i]) {
				if !reflectLabelsEqual(expected[i], actual[i]) {
					errors = append(errors, fmt.Sprintf("TRY[%s] %s [%d]: mismatch labels, want '%v', got '%v'", check.Name, queryURL, i, expected[i].Labels, actual[i].Labels))
				}

				if math.Abs(actual[i].Value-expected[i].Value) > 1e-9 {
					errors = append(errors, fmt.Sprintf("TRY[%s] %s [%d]: mismatch value, want %g, got %g (labels %v)", check.Name, queryURL, i, expected[i].Value, actual[i].Value, actual[i].Labels))
				}
			}
		}
	}

	return errors
}

func reflectLabelsEqual(a, b PromSample) bool {
	if len(a.Labels) != len(b.Labels) {
		return false
	}

	for k, v := range a.Labels {
		if b.Labels[k] != v {
			return false
		}
	}

	return true
}
