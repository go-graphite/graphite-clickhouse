package http

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoHTTPOverTCPHTTPS(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	}))
	defer server.Close()

	req, err := http.NewRequest(http.MethodPost, server.URL+"/?query_id=abc", nil)
	require.NoError(t, err)

	transport := &http.Transport{
		DialContext:     (&net.Dialer{}).DialContext,
		TLSClientConfig: server.Client().Transport.(*http.Transport).TLSClientConfig,
	}

	resp, err := DoHTTPOverTCP(context.Background(), transport, req, 10*time.Second)
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "OK", string(body))
}

func TestDoHTTPOverTCPNoPlaintextForHTTPS(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	// Read the first byte the client sends, then close: the raw listener does
	// not speak TLS, so the handshake is expected to fail.
	firstByte := make(chan byte, 1)
	serve := func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}

		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		buf := make([]byte, 1)

		n, _ := conn.Read(buf)
		if n == 1 {
			firstByte <- buf[0]
		}

		_ = conn.Close()
	}

	go serve()

	req, err := http.NewRequest(http.MethodPost, "https://"+listener.Addr().String()+"/?query_id=abc", nil)
	require.NoError(t, err)

	transport := &http.Transport{
		DialContext: (&net.Dialer{}).DialContext,
	}

	resp, err := DoHTTPOverTCP(context.Background(), transport, req, 10*time.Second)
	if resp != nil {
		_ = resp.Body.Close()
	}

	assert.Error(t, err)

	select {
	case b := <-firstByte:
		assert.NotEqual(t, byte('P'), b, "https request must not reach the wire in plaintext")
		assert.Equal(t, byte(0x16), b, "first byte must be a TLS handshake record")
	case <-time.After(10 * time.Second):
		t.Fatal("listener received no bytes")
	}
}
