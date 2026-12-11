package index

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lomik/graphite-clickhouse/config"
)

func TestWriteJSONEmptyRows(t *testing.T) {
	rows := []string{
		"",
		"testing.leaf",
		"",
		"testing.leaf.node",
		"",
	}

	metrics, err := writeRows(rows)
	if err != nil {
		t.Fatalf("Error during transform or unmarshal: %s", err)
	}

	if len(metrics) != 2 {
		t.Fatalf("Wrong metrics slice length = %d: %s", len(metrics), metrics)
	}

	if metrics[0] != "testing.leaf" || metrics[1] != "testing.leaf.node" {
		t.Fatalf("Wrong metrics contents: %s", metrics)
	}
}

func TestWriteJSONNonleafRows(t *testing.T) {
	rows := []string{
		"testing.leaf",
		"testing.nonleaf.",
		"testing.leaf.node",
		"testing.\"broken\".node",
	}

	metrics, err := writeRows(rows)
	if err != nil {
		t.Fatalf("Error during transform or unmarshal: %s", err)
	}

	if len(metrics) != 3 {
		t.Fatalf("Wrong metrics slice length = %d: %s", len(metrics), metrics)
	}

	if metrics[0] != "testing.leaf" || metrics[1] != "testing.leaf.node" || metrics[2] != "testing.\"broken\".node" {
		t.Fatalf("Wrong metrics contents: %s", metrics)
	}
}

func TestWriteJSONEmptyIndex(t *testing.T) {
	rows := []string{}

	metrics, err := writeRows(rows)
	if err != nil {
		t.Fatalf("Error during transform or unmarshal: %s", err)
	}

	if len(metrics) != 0 {
		t.Fatalf("Wrong metrics slice length = %d: %s", len(metrics), metrics)
	}
}

func indexForBytes(b []byte) *Index {
	buffer := bytes.NewBuffer(b)

	return &Index{
		config:     nil,
		rowsReader: io.NopCloser(buffer),
	}
}

func writeRows(rows []string) ([]string, error) {
	rowsBytes := []byte(strings.Join(rows, string('\n')))
	index := indexForBytes(rowsBytes)
	mockResponse := httptest.NewRecorder()

	err := index.WriteJSON(mockResponse)
	if err != nil {
		return nil, err
	}

	var metrics []string

	err = json.Unmarshal(mockResponse.Body.Bytes(), &metrics)
	if err != nil {
		return nil, err
	}

	return metrics, nil
}

// TestIndexHandlerSanitizesClickHouseErrors proves /metrics/index.json does
// not echo the ClickHouse error body: the answer is the sanitized one
// clickhouse.HandleError gives for the storage error.
func TestIndexHandlerSanitizesClickHouseErrors(t *testing.T) {
	const chBody = "Code: 60. DB::Exception: Table default.graphite_tagged doesn't exist (UNKNOWN_TABLE)"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(chBody))
	}))
	defer srv.Close()

	cfg := config.New()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.IndexTable = "graphite_tagged"

	h := NewHandler(cfg)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics/index.json", nil))

	body := w.Body.String()
	if strings.Contains(body, "DB::Exception") || strings.Contains(body, "doesn't exist") {
		t.Fatalf("ClickHouse error body leaked into index error answer: %s", body)
	}

	// a missing default table maps to 503 "Storage default tables damaged"
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 with the HandleError answer, got %d: %s", w.Code, body)
	}

	if !strings.Contains(body, "Storage default tables damaged") {
		t.Fatalf("expected the generic HandleError message, got: %s", body)
	}
}
