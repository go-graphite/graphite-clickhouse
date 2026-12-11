package clickhouse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_extractClickhouseError(t *testing.T) {
	tests := []struct {
		errStr      string
		wantStatus  int
		wantMessage string
	}{
		{
			errStr:      "clickhouse response status 500: Code: 158. DB::Exception: Received from host:9000. DB::Exception: Limit for rows (controlled by 'max_rows_to_read' setting) exceeded, max rows: 10.00, current rows: 8.19 thousand. (TOO_MANY_ROWS) (version 22.2.2.1)\n",
			wantStatus:  http.StatusForbidden,
			wantMessage: "Storage read limit for rows (controlled by 'max_rows_to_read' setting) exceeded, max rows: 10.00, current rows: 8.19 thousand. (TOO_MANY_ROWS)",
		},
		{

			errStr:      "clickhouse response status 500: Code: 158. DB::Exception: Limit for rows (controlled by 'max_rows_to_read' setting) exceeded, max rows: 1.00, current rows: 50.00. (TOO_MANY_ROWS) (version 22.1.3.7 (official build))\n",
			wantStatus:  http.StatusForbidden,
			wantMessage: "Storage read limit for rows (controlled by 'max_rows_to_read' setting) exceeded, max rows: 1.00, current rows: 50.00. (TOO_MANY_ROWS)",
		},
		{
			errStr:      "Malformed response from clickhouse: Code: 241. DB::Exception: Received from host:9000. DB::Exception: Memory limit (for query) exceeded: would use 77.20 GiB (attempt to allocate chunk of 13421776 bytes), maximum: 4.51 GiB: While executing AggregatingTransform. (MEMORY_LIMIT_EXCEEDED) (version 22.2.2.1)\n",
			wantStatus:  http.StatusForbidden,
			wantMessage: "Storage read limit for memory",
		},
		{
			errStr:      "Malformed response from clickhouse : Code: 241. DB::Exception: Received from host:9000. DB::Exception: Memory limit (for query) exceeded: would use 6.66 GiB (attempt to allocate chunk of 8537964 bytes), maximum: 4.51 GiB: (avg_value_size_hint = 208.48085594177246, avg_chars_size = 240.57702713012694, limit = 32768): ... : While executing MergeTreeThread. (MEMORY_LIMIT_EXCEEDED)",
			wantStatus:  http.StatusForbidden,
			wantMessage: "Storage read limit for memory",
		},
		{
			errStr:      "clickhouse response status 404: Code: 60. DB::Exception: Table default.graphite_index does not exist. (UNKNOWN_TABLE) (version 23.12.6.19 (official build))\n",
			wantStatus:  http.StatusServiceUnavailable,
			wantMessage: "Storage default tables damaged",
		},
		{
			errStr:      `clickhouse response status 500: Code: 427, e.displayText() = DB::Exception: OptimizedRegularExpression: cannot compile re2: ^t=.**a*, error: bad repetition operator: **. Look at https://github.com/google/re2/wiki/Syntax for reference. Please note that if you specify regex as an SQL string literal, the slashes have to be additionally escaped. For example, to match an opening brace, write '\(' -- the first slash is for SQL and the second one is for regex: while executing 'FUNCTION match(x :: 0, '^t=.**a*' :: 2) -> match(x, '^t=.**a*') UInt8 : 1': while executing 'FUNCTION arrayExists(__lambda_11 :: 7, Tags :: 3) -> arrayExists(lambda(tuple(x), and(like(x, 't=%'), match(x, '^t=.**a*'))), Tags) UInt8 : 6' (version 21.3.20.1 (official build))`,
			wantStatus:  http.StatusBadRequest,
			wantMessage: "Incorrect regex syntax",
		},
		{
			errStr:      `clickhouse response status 500: Code: 427. DB::Exception: OptimizedRegularExpression: cannot compile re2: ^t=.**a*, error: bad repetition operator: **. Look at https://github.com/google/re2/wiki/Syntax for reference. Please note that if you specify regex as an SQL string literal, the slashes have to be additionally escaped. For example, to match an opening brace, write '\(' -- the first slash is for SQL and the second one is for regex: while executing 'FUNCTION and(like(x, 't=%') :: 3, match(x, '^t=.**a*') :: 1) -> and(like(x, 't=%'), match(x, '^t=.**a*')) UInt8 : 2': while executing 'FUNCTION and(and(greaterOrEquals(Date, '2024-10-28'), lessOrEquals(Date, '2024-10-28')) :: 0, and(equals(Tag1, '__name__=request_success_total.counter'), arrayExists(lambda(tuple(x), equals(x, 'app=test')), Tags), arrayExists(lambda(tuple(x), equals(x, 'project=Test')), Tags), arrayExists(lambda(tuple(x), equals(x, 'environment=TEST')), Tags), arrayExists(lambda(tuple(x), and(like(x, 't=%'), match(x, '^t=.**a*'))), Tags)) :: 3) -> and(and(greaterOrEquals(Date, '2024-10-28'), lessOrEquals(Date, '2024-10-28')), and(equals(Tag1, '__name__=request_success_total.counter'), arrayExists(lambda(tuple(x), equals(x, 'app=test')), Tags), arrayExists(lambda(tuple(x), equals(x, 'project=Test')), Tags), arrayExists(lambda(tuple(x), equals(x, 'environment=TEST')), Tags), arrayExists(lambda(tuple(x), and(like(x, 't=%'), match(x, '^t=.**a*'))), Tags))) UInt8 : 6'. (CANNOT_COMPILE_REGEXP) (version 22.8.21.38 (official build))`,
			wantStatus:  http.StatusBadRequest,
			wantMessage: "Incorrect regex syntax",
		},
		{
			errStr:      "Other error",
			wantStatus:  http.StatusServiceUnavailable,
			wantMessage: "Storage unavailable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.errStr, func(t *testing.T) {
			gotStatus, gotMessage := extractClickhouseError(tt.errStr)
			assert.Equal(t, tt.wantStatus, gotStatus)
			assert.Equal(t, tt.wantMessage, gotMessage)
		})
	}
}

// TestSanitizeErrorBodies pins the contract that upstream response bodies
// (ClickHouse DB::Exception texts, reverse-proxy error pages with internal
// service names) must never reach the client: HandleError answers with
// generic messages only, and 5xx responses -- which used to carry the whole
// body inside the error -- now carry just the status, keeping the body for
// the server log.
func TestSanitizeErrorBodies(t *testing.T) {
	const body404 = "Code: 60. DB::Exception: Table default.graphite_tagged doesn't exist (UNKNOWN_TABLE)"

	tests := []struct {
		name        string
		respCode    int
		respBody    string
		wantErrText string // what the error carries (server-side only)
		wantStatus  int    // status HandleError answers with
		wantAnswer  string // HandleError's answer body
	}{
		{
			name:        "404 table does not exist",
			respCode:    http.StatusNotFound,
			respBody:    body404,
			wantErrText: "clickhouse response status 404: " + body404,
			// the body stays in the error for the log, but HandleError
			// replaces it with a generic message
			wantStatus: http.StatusServiceUnavailable,
			wantAnswer: "Storage default tables damaged",
		},
		{
			name:     "502 with reverse-proxy internal detail",
			respCode: http.StatusBadGateway,
			respBody: "<html>502 Bad Gateway</html> secret-internal-detail",
			// the 5xx error must not carry the upstream body at all
			wantErrText: "clickhouse response status 502",
			wantStatus:  http.StatusBadGateway,
			wantAnswer:  "clickhouse response status 502",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.respCode)
				_, _ = w.Write([]byte(tt.respBody))
			}))
			defer srv.Close()

			_, _, _, err := Query(context.Background(), srv.URL, "SELECT 1", Options{Timeout: 5 * time.Second}, nil)
			require.Error(t, err)

			// what the server keeps internally (logs)
			assert.Equal(t, tt.wantErrText, err.Error())

			// what the client gets: HandleError's sanitized answer
			w := httptest.NewRecorder()
			status, _ := HandleError(w, err)
			assert.Equal(t, tt.wantStatus, status)
			assert.Equal(t, tt.wantAnswer, strings.TrimSpace(w.Body.String()))
			assert.NotContains(t, w.Body.String(), "DB::Exception")
			assert.NotContains(t, w.Body.String(), "doesn't exist")
			assert.NotContains(t, w.Body.String(), "secret-internal-detail")
		})
	}
}
