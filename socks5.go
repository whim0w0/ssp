package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"time"
)

// tunnelOne handles one SOCKS5 CONNECT request and relays bytes to its destination.
func tunnelOne(c net.Conn) error {
	return tunnelOneContext(context.Background(), c)
}

func tunnelOneContext(ctx context.Context, c net.Conn) error {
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
	out, e := (&net.Dialer{Timeout: 15 * time.Second}).DialContext(ctx, "tcp", dest)
	if e != nil {
		_, _ = c.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return e
	}
	defer out.Close()
	// 服务取消时同时打断目标端读取，不能仅关闭 SOCKS 入站连接。
	stop := context.AfterFunc(ctx, func() { _ = out.Close() })
	defer stop()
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
