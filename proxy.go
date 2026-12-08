package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"

	"golang.org/x/crypto/ssh"
)

// runProxy accepts local SOCKS clients and carries their streams over a fixed SSH channel pool.
func runProxy(client *ssh.Client, shellIn io.Writer, input <-chan byte, listenAddr string, port int, remoteBin string, channelCount int, remotePort *atomic.Int64, keepaliveErr <-chan error) error {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return err
	}
	pool, err := newMuxPool(client, port, remoteBin, channelCount)
	if err != nil {
		_ = ln.Close()
		return err
	}
	defer ln.Close()
	fmt.Printf("\r\nSOCKS5 active at %s using %d SSH channel(s). Press Ctrl+C to stop the server and return to SSH.\r\n", listenAddr, channelCount)
	accepted := make(chan net.Conn)
	acceptErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		for {
			c, e := ln.Accept()
			if e != nil {
				select {
				case acceptErr <- e:
				case <-done:
				}
				return
			}
			select {
			case accepted <- c:
			case <-done:
				_ = c.Close()
				return
			}
		}
	}()
	var wg sync.WaitGroup
	var connsMu sync.Mutex
	conns := make(map[net.Conn]struct{})
	cleanup := func() {
		close(done)
		pool.Close()
		remotePort.Store(0)
		_ = ln.Close()
		connsMu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		connsMu.Unlock()
		wg.Wait()
	}
	defer cleanup()
	for {
		select {
		case b, ok := <-input:
			if !ok || b == 3 {
				_, _ = shellIn.Write([]byte{3})
				return nil
			}
		case c := <-accepted:
			connsMu.Lock()
			conns[c] = struct{}{}
			connsMu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.Close()
				defer func() { connsMu.Lock(); delete(conns, c); connsMu.Unlock() }()
				if e := pool.Open(c); e != nil {
					log.Printf("SOCKS: %v", e)
				}
			}()
		case e := <-acceptErr:
			_, _ = shellIn.Write([]byte{3})
			return e
		case e, ok := <-keepaliveErr:
			if !ok {
				keepaliveErr = nil
				continue
			}
			if e == nil {
				continue
			}
			return fmt.Errorf("SSH keepalive failed: %w", e)
		}
	}
}
