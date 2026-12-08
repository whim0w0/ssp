package main

import (
	"context"
	"testing"
	"time"
)

func TestKeepaliveDisabled(t *testing.T) {
	if ch := startKeepalive(context.Background(), nil, 0); ch != nil {
		t.Fatal("disabled keepalive must return nil")
	}
}

func TestKeepaliveCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ch := startKeepalive(ctx, nil, time.Hour)
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("cancellation should close without reporting connection failure")
		}
	case <-time.After(time.Second):
		t.Fatal("keepalive did not stop after cancellation")
	}
}
