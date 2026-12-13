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
	req.Header.Set("X-ClickHouse-User", "default")
	req.Header.Set("X-ClickHouse-Key", "secret")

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

// TestDoHTTPOverTCPClosesConnOnReadError proves the conn is closed on the
// error returns after dial: the server side sees EOF as soon as DoHTTPOverTCP
// gives up, instead of the conn leaking one fd per failed progress-check
// query.
func TestDoHTTPOverTCPClosesConnOnReadError(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	// the server side accepts the conn and reads until the client closes;
	// io.Copy maps the client's EOF to a nil error, so nil proves the client
	// closed its side, while a read deadline error proves it leaked the conn
	eof := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			eof <- err
			return
		}
		defer conn.Close()

		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = io.Copy(io.Discard, conn)
		eof <- err
	}()

	req, err := http.NewRequest(http.MethodPost, "http://"+listener.Addr().String()+"/?query_id=abc", nil)
	require.NoError(t, err)

	transport := &http.Transport{
		DialContext: (&net.Dialer{}).DialContext,
	}

	// the silent server never answers: the read times out and DoHTTPOverTCP
	// must give up with an error
	_, err = DoHTTPOverTCP(context.Background(), transport, req, 100*time.Millisecond)
	assert.Error(t, err)

	select {
	case err := <-eof:
		assert.NoError(t, err, "the client must close the conn on error returns")
	case <-time.After(6 * time.Second):
		t.Fatal("the client leaked the conn: the server side never saw EOF")
	}
}

// TestDoHTTPOverTCPTLSHandshakeBoundedByTimeout proves the conn deadline is
// set BEFORE the TLS handshake: a server that accepts the conn but never
// completes the handshake must not hold the client forever -- the handshake
// is bounded by `timeout`, not only by ctx.
func TestDoHTTPOverTCPTLSHandshakeBoundedByTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	// accept the conn and hold it open without ever answering the handshake
	hold := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		<-hold
		_ = conn.Close()
	}()
	defer close(hold)

	req, err := http.NewRequest(http.MethodPost, "https://"+listener.Addr().String()+"/?query_id=abc", nil)
	require.NoError(t, err)

	transport := &http.Transport{
		DialContext: (&net.Dialer{}).DialContext,
	}

	done := make(chan error, 1)
	go func() {
		_, err := DoHTTPOverTCP(context.Background(), transport, req, 200*time.Millisecond)
		done <- err
	}()

	select {
	case err := <-done:
		assert.Error(t, err, "the handshake must fail on the conn deadline")
	case <-time.After(5 * time.Second):
		t.Fatal("the TLS handshake is not bounded by the timeout: the conn deadline must be set before the handshake")
	}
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
	req.Header.Set("X-ClickHouse-User", "default")
	req.Header.Set("X-ClickHouse-Key", "secret")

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
