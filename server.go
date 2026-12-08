package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// serveRemote listens on a private loopback port for streams from remote pipe-client commands.
func serveRemote() error {
	// The dynamic loopback port is kept out of public interfaces. The client
	// extracts this marker from the interactive shell's output.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	fmt.Printf("\r\nSSP_READY:%d\r\n", ln.Addr().(*net.TCPAddr).Port)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	return serveRemoteConnections(ctx, ln)
}

// serveRemoteConnections 统一管理监听器和活动连接的退出。
func serveRemoteConnections(ctx context.Context, ln net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	var mu sync.Mutex
	conns := make(map[net.Conn]struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for c := range conns {
			_ = c.Close()
		}
	}()
	var wg sync.WaitGroup
	defer func() {
		cancel()
		<-stopped
		wg.Wait()
		fmt.Print("SSP_STOPPED\r\n")
	}()
	for {
		c, e := ln.Accept()
		if e != nil {
			break
		}
		mu.Lock()
		if ctx.Err() != nil {
			mu.Unlock()
			_ = c.Close()
			break
		}
		conns[c] = struct{}{}
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer c.Close()
			defer func() { mu.Lock(); delete(conns, c); mu.Unlock() }()
			if e := tunnelOneContext(ctx, c); e != nil {
				log.Printf("tunnel: %v", e)
			}
		}()
	}
	return nil
}

// servePipeClient bridges one SSH exec channel's stdin/stdout to the manually
// started server's loopback listener. Stdout carries tunnel bytes only.
func servePipeClient(port int) error {
	upstream, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 10*time.Second)
	if err != nil {
		return fmt.Errorf("connect to local ssp server on 127.0.0.1:%d: %w", port, err)
	}
	defer upstream.Close()
	copyDone := make(chan error, 1)
	go func() {
		_, e := io.Copy(upstream, os.Stdin)
		if tcp, ok := upstream.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		copyDone <- e
	}()
	_, copyErr := io.Copy(os.Stdout, upstream)
	_ = upstream.Close()
	inputErr := <-copyDone
	if copyErr != nil {
		return copyErr
	}
	if inputErr != nil && !errors.Is(inputErr, net.ErrClosed) {
		return inputErr
	}
	return nil
}
