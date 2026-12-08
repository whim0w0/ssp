package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"time"

	"golang.org/x/crypto/ssh"
)

// startKeepalive 随会话取消退出；正在等待的请求由会话所有者关闭 SSH 连接来解除。
func startKeepalive(ctx context.Context, client *ssh.Client, interval time.Duration) <-chan error {
	if interval == 0 {
		return nil
	}
	errCh := make(chan error, 1)
	go func() {
		defer close(errCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			_, _, err := client.SendRequest("keepalive@openssh.com", true, nil)
			if err != nil {
				errCh <- err
				_ = client.Close()
				return
			}
		}
	}()
	return errCh
}

// dialSSH opens the SSH transport directly or through an optional SOCKS5 proxy.
func dialSSH(target string, cfg *ssh.ClientConfig, socksAddr string, keepalive time.Duration) (*ssh.Client, error) {
	var conn net.Conn
	var err error
	if socksAddr == "" {
		conn, err = net.DialTimeout("tcp", target, cfg.Timeout)
	} else {
		conn, err = dialSOCKS5(socksAddr, target, cfg.Timeout)
	}
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok && keepalive > 0 {
		_ = tcp.SetKeepAlive(true)
		_ = tcp.SetKeepAlivePeriod(keepalive)
	}
	if cfg.Timeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(cfg.Timeout))
	}
	cc, chans, reqs, err := ssh.NewClientConn(conn, target, cfg)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return ssh.NewClient(cc, chans, reqs), nil
}

// dialSOCKS5 creates an unauthenticated SOCKS5 CONNECT stream to the SSH host.
func dialSOCKS5(proxyAddr, target string, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", proxyAddr, timeout)
	if err != nil {
		return nil, fmt.Errorf("connect to SOCKS5 proxy %s: %w", proxyAddr, err)
	}
	failed := true
	defer func() {
		if failed {
			_ = conn.Close()
		}
	}()
	if timeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(timeout))
	}
	if _, err = conn.Write([]byte{5, 1, 0}); err != nil {
		return nil, err
	}
	method := make([]byte, 2)
	if _, err = io.ReadFull(conn, method); err != nil {
		return nil, err
	}
	if method[0] != 5 || method[1] != 0 {
		return nil, errors.New("SOCKS5 proxy must allow no-authentication connections")
	}
	host, portText, err := net.SplitHostPort(target)
	if err != nil {
		return nil, fmt.Errorf("invalid SSH target %q: %w", target, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid SSH port %q", portText)
	}

	request := []byte{5, 1, 0}
	if ip := net.ParseIP(host); ip != nil {
		if ip4 := ip.To4(); ip4 != nil {
			request = append(request, 1)
			request = append(request, ip4...)
		} else {
			request = append(request, 4)
			request = append(request, ip.To16()...)
		}
	} else {
		if len(host) == 0 || len(host) > 255 {
			return nil, errors.New("SOCKS5 target hostname must be 1..255 bytes")
		}
		request = append(request, 3, byte(len(host)))
		request = append(request, host...)
	}
	request = append(request, byte(port>>8), byte(port))
	if _, err = conn.Write(request); err != nil {
		return nil, err
	}
	response := make([]byte, 4)
	if _, err = io.ReadFull(conn, response); err != nil {
		return nil, err
	}
	if response[0] != 5 || response[1] != 0 {
		return nil, fmt.Errorf("SOCKS5 CONNECT failed with reply code %d", response[1])
	}
	var boundLen int
	switch response[3] {
	case 1:
		boundLen = 4
	case 4:
		boundLen = 16
	case 3:
		b := []byte{0}
		if _, err = io.ReadFull(conn, b); err != nil {
			return nil, err
		}
		boundLen = int(b[0])
	default:
		return nil, errors.New("invalid SOCKS5 bound address type")
	}
	if _, err = io.CopyN(io.Discard, conn, int64(boundLen+2)); err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	failed = false
	return conn, nil
}

// loadSigner reads and parses an unencrypted SSH private key.
func loadSigner(path string) (ssh.Signer, error) {
	b, e := os.ReadFile(path)
	if e != nil {
		return nil, e
	}
	s, e := ssh.ParsePrivateKey(b)
	if e == nil {
		return s, nil
	}
	if _, ok := e.(*ssh.PassphraseMissingError); ok {
		return nil, errors.New("encrypted keys are not yet supported; use an unencrypted key dedicated to this tool")
	}
	return nil, e
}

// portOf extracts the port from host:port, defaulting to SSH port 22.
func portOf(addr string) string {
	_, p, e := net.SplitHostPort(addr)
	if e != nil {
		return "22"
	}
	return p
}

// hostWithoutPort returns the host portion when addr is in host:port form.
func hostWithoutPort(addr string) string {
	h, _, e := net.SplitHostPort(addr)
	if e != nil {
		return addr
	}
	return h
}
