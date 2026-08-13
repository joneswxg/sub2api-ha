package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHTTPServerComponentClosesListenerWhenDrainDeadlineExpires(t *testing.T) {
	started := make(chan struct{})
	server := &http.Server{
		Addr: "127.0.0.1:0",
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			<-r.Context().Done()
		}),
	}
	lifecycle := newHTTPServerLifecycle(server)
	require.NoError(t, lifecycle.Start(context.Background()))

	request, err := http.NewRequest(http.MethodGet, "http://"+lifecycle.listener.Addr().String(), nil)
	require.NoError(t, err)
	responseErr := make(chan error, 1)
	go func() {
		response, err := http.DefaultClient.Do(request)
		if response != nil {
			_ = response.Body.Close()
		}
		responseErr <- err
	}()
	require.Eventually(t, func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, lifecycle.Stop(ctx), context.DeadlineExceeded)
	require.Error(t, <-responseErr)

	listener, err := net.Listen("tcp", server.Addr)
	require.NoError(t, err)
	require.NoError(t, listener.Close())
}

func TestHTTPServerComponentClosesHijackedConnectionWhenDrainDeadlineExpires(t *testing.T) {
	started := make(chan struct{})
	server := &http.Server{Addr: "127.0.0.1:0", Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		require.NoError(t, err)
		close(started)
		_, _ = conn.Read(make([]byte, 1))
		_ = conn.Close()
	})}
	lifecycle := newHTTPServerLifecycle(server)
	require.NoError(t, lifecycle.Start(context.Background()))

	conn, err := net.DialTimeout("tcp", lifecycle.listener.Addr().String(), time.Second)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("GET / HTTP/1.1\r\nHost: test\r\n\r\n"))
	require.NoError(t, err)
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, lifecycle.Stop(ctx), context.DeadlineExceeded)
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	_, err = conn.Read(make([]byte, 1))
	require.Error(t, err)
}

func TestHTTPServerComponentBindsAndReleasesListener(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())

	server := &http.Server{Addr: addr, Handler: http.NewServeMux()}
	component := newHTTPServerComponent(server)
	require.NoError(t, component.Start(context.Background()))

	connected, err := net.DialTimeout("tcp", addr, time.Second)
	require.NoError(t, err)
	require.NoError(t, connected.Close())

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, component.Stop(ctx))

	listener, err = net.Listen("tcp", addr)
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	require.Error(t, component.Start(context.Background()))
}
