package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/runtime"
)

type httpServerLifecycle struct {
	server   *http.Server
	listener net.Listener
	stopped  bool
	mu       sync.Mutex
	connMu   sync.Mutex
	hijacked map[net.Conn]struct{}
}

type lifecycleListener struct {
	net.Listener
	lifecycle *httpServerLifecycle
}

type lifecycleConnection struct {
	net.Conn
	closeOnce sync.Once
	onClose   func()
}

func (l *lifecycleListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	wrapped := &lifecycleConnection{Conn: conn}
	wrapped.onClose = func() {
		l.lifecycle.untrackConnection(wrapped)
	}
	return wrapped, nil
}

func (c *lifecycleConnection) Close() error {
	err := c.Conn.Close()
	c.closeOnce.Do(c.onClose)
	return err
}

func newHTTPServerLifecycle(server *http.Server) *httpServerLifecycle {
	lifecycle := &httpServerLifecycle{server: server, hijacked: make(map[net.Conn]struct{})}
	server.ConnState = lifecycle.trackConnection
	return lifecycle
}

func newHTTPServerComponent(server *http.Server) runtime.Component {
	lifecycle := newHTTPServerLifecycle(server)
	return runtime.Component{
		Name:  "http-server",
		Roles: []runtime.Role{runtime.RoleAPI},
		Start: lifecycle.Start,
		Stop:  lifecycle.Stop,
	}
}

func (l *httpServerLifecycle) Start(context.Context) error {
	if l.server == nil {
		return errors.New("nil HTTP server")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return errors.New("HTTP server lifecycle cannot restart after shutdown")
	}
	if l.listener != nil {
		return nil
	}
	listener, err := net.Listen("tcp", l.server.Addr)
	if err != nil {
		return err
	}
	l.listener = &lifecycleListener{Listener: listener, lifecycle: l}
	go func() {
		if err := l.server.Serve(l.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server stopped unexpectedly: %v", err)
		}
	}()
	return nil
}

func (l *httpServerLifecycle) trackConnection(conn net.Conn, state http.ConnState) {
	if state != http.StateHijacked {
		return
	}
	l.connMu.Lock()
	defer l.connMu.Unlock()
	l.hijacked[conn] = struct{}{}
}

func (l *httpServerLifecycle) untrackConnection(conn net.Conn) {
	l.connMu.Lock()
	defer l.connMu.Unlock()
	delete(l.hijacked, conn)
}

func (l *httpServerLifecycle) closeHijacked() {
	l.connMu.Lock()
	connections := make([]net.Conn, 0, len(l.hijacked))
	for conn := range l.hijacked {
		connections = append(connections, conn)
	}
	l.connMu.Unlock()
	for _, conn := range connections {
		_ = conn.Close()
	}
}

func (l *httpServerLifecycle) waitForHijacked(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		l.connMu.Lock()
		remaining := len(l.hijacked)
		l.connMu.Unlock()
		if remaining == 0 || ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (l *httpServerLifecycle) Stop(ctx context.Context) error {
	if l.server == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.listener == nil {
		return nil
	}
	shutdownErr := l.server.Shutdown(ctx)
	l.waitForHijacked(ctx)
	if ctx.Err() != nil {
		l.closeHijacked()
		shutdownErr = errors.Join(shutdownErr, ctx.Err())
	}
	if closeErr := l.server.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
		shutdownErr = errors.Join(shutdownErr, closeErr)
	}
	l.listener = nil
	l.stopped = true
	return shutdownErr
}
