package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadClientConfigDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("host: example.org\nuser: alice\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, keepalive, err := loadClientConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "example.org:22" || cfg.Listen != "127.0.0.1:1080" || cfg.RemoteBin != "ssp" || cfg.Channels != 1 || keepalive != 30*time.Second {
		t.Fatalf("unexpected defaults: %+v, %s", cfg, keepalive)
	}
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name, host, user, keepalive string
		channels                    int
		want                        string
	}{
		{"host", "", "alice", "30s", 1, "host and user"},
		{"user", "example.org", "", "30s", 1, "host and user"},
		{"negative keepalive", "example.org", "alice", "-1s", 1, "keepalive"},
		{"bad keepalive", "example.org", "alice", "bad", 1, "keepalive"},
		{"zero channels", "example.org", "alice", "30s", 0, "channels"},
		{"too many channels", "example.org", "alice", "30s", 257, "channels"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := clientConfig{Host: tt.host, User: tt.user, Keepalive: tt.keepalive, Channels: tt.channels}
			if _, err := cfg.normalize(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("expected %q, got %v", tt.want, err)
			}
		})
	}
}

func TestConfigExplicitValues(t *testing.T) {
	cfg := clientConfig{Host: "example.org:2222", User: "alice", Channels: 256, Keepalive: "0s"}
	interval, err := cfg.normalize()
	if err != nil || interval != 0 || cfg.Host != "example.org:2222" {
		t.Fatalf("normalize: %+v, %s, %v", cfg, interval, err)
	}
	if cfg.Key == "" || cfg.Listen == "" || cfg.RemoteBin == "" {
		t.Fatal("empty fields were not defaulted")
	}
}

func TestLoadClientConfigErrors(t *testing.T) {
	if _, _, err := loadClientConfig(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("expected missing file error")
	}
	path := filepath.Join(t.TempDir(), "invalid.yaml")
	if err := os.WriteFile(path, []byte("host: ["), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadClientConfig(path); err == nil {
		t.Fatal("expected YAML error")
	}
}
