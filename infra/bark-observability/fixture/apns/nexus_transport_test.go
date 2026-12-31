package apns

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sideshow/apns2"
)

// Lose only the server-to-client direction of the first TCP connection.
// Swallow encrypted frames after TLS setup, leaving the socket apparently open.
type silentListener struct {
	net.Listener
	connections atomic.Int32
	silent      atomic.Bool
	dropped     atomic.Int32
	closed      chan struct{}
}

func (l *silentListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil && l.connections.Add(1) == 1 {
		c = &silentConn{Conn: c, listener: l}
	}
	return c, err
}

type silentConn struct {
	net.Conn
	listener *silentListener
}

func (c *silentConn) Write(p []byte) (int, error) {
	if c.listener.silent.Load() {
		c.listener.dropped.Add(1)
		return len(p), nil
	}
	return c.Conn.Write(p)
}

func (c *silentConn) Close() error {
	select {
	case c.listener.closed <- struct{}{}:
	default:
	}
	return c.Conn.Close()
}

func TestAPNSIdleConnection(t *testing.T) {
	for _, name := range []string{"legacy_timeout", "expire_idle", "failed_health_check"} {
		t.Run(name, func(t *testing.T) {
			var posts atomic.Int32
			s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != 2 || r.Method != http.MethodPost || r.TLS == nil {
					t.Errorf("expected TLS HTTP/2 POST, got %s %s", r.Proto, r.Method)
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Errorf("reading fixture: %v", err)
				}
				posts.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			wire := &silentListener{Listener: s.Listener, closed: make(chan struct{}, 1)}
			s.Listener = wire
			s.EnableHTTP2 = true
			s.StartTLS()
			defer s.Close()

			roots := x509.NewCertPool()
			roots.AddCert(s.Certificate())
			tr := newAPNSTransport(roots)
			if tr.IdleConnTimeout != time.Minute || tr.ReadIdleTimeout != apns2.ReadIdleTimeout || tr.ReadIdleTimeout <= 0 {
				t.Fatalf("unexpected idle policy: idle=%s read=%s", tr.IdleConnTimeout, tr.ReadIdleTimeout)
			}
			const idle = 500 * time.Millisecond
			switch name {
			case "failed_health_check":
				tr.ReadIdleTimeout, tr.PingTimeout = idle, idle
			case "expire_idle":
				tr.IdleConnTimeout = idle
			case "legacy_timeout":
				tr.IdleConnTimeout, tr.ReadIdleTimeout = 0, 0
			}
			c := &apns2.Client{Host: s.URL, HTTPClient: &http.Client{Transport: tr}}
			defer c.CloseIdleConnections()
			push := func(n int32, connection string, timeout bool) {
				t.Helper()
				limit := 5 * time.Second
				if timeout {
					limit = time.Second
				}
				trace, snapshot := newPushTrace()
				ctx, cancel := context.WithTimeout(httptrace.WithClientTrace(t.Context(), trace), limit)
				defer cancel()
				resp, err := c.PushWithContext(ctx, &apns2.Notification{
					DeviceToken: "loopback", Payload: map[string]string{"fixture": "local"},
				})
				got := snapshot()
				t.Logf("push %d: %+v, posts=%d", n, got, posts.Load())
				if timeout {
					if !errors.Is(err, context.DeadlineExceeded) || wire.dropped.Load() == 0 {
						t.Fatalf("expected a lost response and deadline, got %v", err)
					}
				} else if err != nil || resp == nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("expected APNs fixture acceptance, got %v, %v", resp, err)
				}
				if got != (PushTrace{Connection: connection, Written: true, FirstByte: !timeout}) {
					t.Fatalf("unexpected transport milestones: %+v", got)
				}
				if posts.Load() != n {
					t.Fatalf("expected %d POSTs, got %d", n, posts.Load())
				}
			}
			push(1, "new", false)
			push(2, "reused", false)
			wire.silent.Store(true)
			if name == "failed_health_check" {
				select {
				case <-wire.closed:
					if wire.dropped.Load() == 0 {
						t.Fatal("no lost health check reply")
					}
				case <-time.After(5 * time.Second):
					t.Fatal("client kept unresponsive connection")
				}
			} else {
				time.Sleep(2 * idle)
			}
			if name == "legacy_timeout" {
				push(3, "reused", true)
			} else {
				push(3, "new", false)
			}
		})
	}
}
