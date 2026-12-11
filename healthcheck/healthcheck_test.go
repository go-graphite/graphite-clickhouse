package healthcheck

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/stretchr/testify/assert"
)

// TestHealthcheckClickHouseDown verifies that an unreachable ClickHouse
// (connection refused) makes ServeHTTP answer 503 with a non-empty body
// instead of dereferencing the nil response, and that the failed state is
// cached for the 10s check interval (a second call also answers 503).
func TestHealthcheckClickHouseDown(t *testing.T) {
	cfg := config.New()
	cfg.ClickHouse.URL = "http://127.0.0.1:1"
	cfg.ClickHouse.IndexTable = "graphite_index"

	h := NewHandler(cfg)

	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/healthcheck", nil)
		h.ServeHTTP(w, r)

		assert.Equal(t, http.StatusServiceUnavailable, w.Code, "call %d", i+1)
		assert.NotEmpty(t, w.Body.String(), "call %d", i+1)
	}
}

// TestHealthcheckClickHouseUp verifies that a ClickHouse answering 200 keeps
// the healthcheck on the success path.
func TestHealthcheckClickHouseUp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := config.New()
	cfg.ClickHouse.URL = srv.URL
	cfg.ClickHouse.IndexTable = "graphite_index"

	h := NewHandler(cfg)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/healthcheck", nil)
	h.ServeHTTP(w, r)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "Graphite-clickhouse is alive.\n", w.Body.String())
}
