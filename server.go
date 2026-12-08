package main

import (
	"bufio"
	"context"
	"encoding/binary"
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

// serveMuxServer multiplexes many logical TCP connections over one SSH exec stream.
func serveMuxServer(port int) error {
	streams := make(map[uint32]net.Conn)
	var mu sync.Mutex
	var writeMu sync.Mutex
	writeFrame := func(typ byte, id uint32, payload []byte) error {
		var h [9]byte
		h[0] = typ
		binary.BigEndian.PutUint32(h[1:5], id)
		binary.BigEndian.PutUint32(h[5:9], uint32(len(payload)))
		writeMu.Lock()
		defer writeMu.Unlock()
		if err := writeAll(os.Stdout, h[:]); err != nil {
			return err
		}
		if len(payload) > 0 {
			return writeAll(os.Stdout, payload)
		}
		return nil
	}
	closeStream := func(id uint32) {
		mu.Lock()
		c := streams[id]
		delete(streams, id)
		mu.Unlock()
		if c != nil {
			_ = c.Close()
		}
	}
	for {
		var h [9]byte
		if _, err := io.ReadFull(os.Stdin, h[:]); err != nil {
			break
		}
		size := binary.BigEndian.Uint32(h[5:9])
		if size > muxMaxFrame {
			return errors.New("invalid multiplex frame length")
		}
		payload := make([]byte, int(size))
		if _, err := io.ReadFull(os.Stdin, payload); err != nil {
			return err
		}
		id, typ := binary.BigEndian.Uint32(h[1:5]), h[0]
		switch typ {
		case muxOpen:
			c, e := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 15*time.Second)
			if e != nil {
				_ = writeFrame(muxOpenErr, id, nil)
				continue
			}
			mu.Lock()
			streams[id] = c
			mu.Unlock()
			if e = writeFrame(muxOpenOK, id, nil); e != nil {
				return e
			}
			go func(id uint32, c net.Conn) {
				buf := make([]byte, muxMaxFrame)
				for {
					n, e := c.Read(buf)
					if n > 0 {
						if x := writeFrame(muxData, id, buf[:n]); x != nil {
							closeStream(id)
							return
						}
					}
					if e != nil {
						_ = writeFrame(muxClose, id, nil)
						closeStream(id)
						return
					}
				}
			}(id, c)
		case muxData:
			mu.Lock()
			c := streams[id]
			mu.Unlock()
			if c != nil {
				if _, err := c.Write(payload); err != nil {
					closeStream(id)
					_ = writeFrame(muxClose, id, nil)
				}
			}
		case muxClose:
			closeStream(id)
		default:
			return fmt.Errorf("unknown multiplex frame type %d", typ)
		}
	}
	mu.Lock()
	for _, c := range streams {
		_ = c.Close()
	}
	mu.Unlock()
	return nil
}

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
	go func() { <-ctx.Done(); _ = ln.Close() }()
	var wg sync.WaitGroup
	for {
		c, e := ln.Accept()
		if e != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer c.Close()
			if e := tunnelOne(c); e != nil {
				log.Printf("tunnel: %v", e)
			}
		}()
	}
	wg.Wait()
	fmt.Print("SSP_STOPPED\r\n")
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

// tunnelOne handles one SOCKS5 CONNECT request and relays bytes to its destination.
func tunnelOne(c net.Conn) error {
	// Negotiate SOCKS5 no-authentication, then accept CONNECT requests only.
	// Domain names are resolved here, on the server side.
	_ = c.SetDeadline(time.Now().Add(20 * time.Second))
	r := bufio.NewReader(c)
	h := make([]byte, 2)
	if _, e := io.ReadFull(r, h); e != nil {
		return e
	}
	if h[0] != 5 {
		return errors.New("bad SOCKS version")
	}
	m := make([]byte, int(h[1]))
	if _, e := io.ReadFull(r, m); e != nil {
		return e
	}
	if _, e := c.Write([]byte{5, 0}); e != nil {
		return e
	}
	req := make([]byte, 4)
	if _, e := io.ReadFull(r, req); e != nil {
		return e
	}
	if req[0] != 5 || req[1] != 1 {
		return errors.New("only CONNECT is supported")
	}
	var host string
	switch req[3] {
	case 1:
		b := make([]byte, 4)
		if _, e := io.ReadFull(r, b); e != nil {
			return e
		}
		host = net.IP(b).String()
	case 3:
		n, e := r.ReadByte()
		if e != nil {
			return e
		}
		b := make([]byte, int(n))
		if _, e = io.ReadFull(r, b); e != nil {
			return e
		}
		host = string(b)
	case 4:
		b := make([]byte, 16)
		if _, e := io.ReadFull(r, b); e != nil {
			return e
		}
		host = net.IP(b).String()
	default:
		return errors.New("bad address type")
	}
	p := make([]byte, 2)
	if _, e := io.ReadFull(r, p); e != nil {
		return e
	}
	dest := net.JoinHostPort(host, strconv.Itoa(int(binary.BigEndian.Uint16(p))))
	out, e := net.DialTimeout("tcp", dest, 15*time.Second)
	if e != nil {
		_, _ = c.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return e
	}
	defer out.Close()
	_ = c.SetDeadline(time.Time{})
	if _, e = c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0}); e != nil {
		return e
	}
	// Copy in both directions and wait for both halves so TCP half-close works.
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(out, r)
		if x, ok := out.(*net.TCPConn); ok {
			_ = x.CloseWrite()
		}
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(c, out)
		if x, ok := c.(*net.TCPConn); ok {
			_ = x.CloseWrite()
		}
		done <- struct{}{}
	}()
	<-done
	<-done
	return nil
}
