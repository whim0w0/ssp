package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// clientConfig 只描述配置；连接和认证由客户端会话负责。
type clientConfig struct {
	Host         string `yaml:"host"`
	User         string `yaml:"user"`
	Key          string `yaml:"key"`
	Password     bool   `yaml:"password"`
	SOCKS5       string `yaml:"socks5"`
	TrustHostKey bool   `yaml:"trust_host_key"`
	Listen       string `yaml:"listen"`
	RemoteBin    string `yaml:"remote_bin"`
	Channels     int    `yaml:"channels"`
	Keepalive    string `yaml:"keepalive"`
}

func defaultClientConfig() clientConfig {
	return clientConfig{Key: filepath.Join(os.Getenv("HOME"), ".ssh", "id_ed25519"), Listen: "127.0.0.1:1080", RemoteBin: "ssp", Channels: 1, Keepalive: "30s"}
}

// loadClientConfig 不建立网络连接，便于独立验证配置。
func loadClientConfig(path string) (clientConfig, time.Duration, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return clientConfig{}, 0, fmt.Errorf("read config %s: %w", path, err)
	}
	cfg := defaultClientConfig()
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return clientConfig{}, 0, fmt.Errorf("parse config %s: %w", path, err)
	}
	keepalive, err := cfg.normalize()
	return cfg, keepalive, err
}

func (cfg *clientConfig) normalize() (time.Duration, error) {
	if cfg.Host == "" || cfg.User == "" {
		return 0, errors.New("config must specify host and user")
	}
	keepalive, err := time.ParseDuration(cfg.Keepalive)
	if err != nil || keepalive < 0 {
		return 0, errors.New("keepalive must be 0 or a positive duration such as 30s")
	}
	if cfg.Channels < 1 || cfg.Channels > 256 {
		return 0, errors.New("channels must be between 1 and 256")
	}
	if cfg.Key == "" {
		cfg.Key = filepath.Join(os.Getenv("HOME"), ".ssh", "id_ed25519")
	}
	if cfg.Listen == "" {
		cfg.Listen = "127.0.0.1:1080"
	}
	if cfg.RemoteBin == "" {
		cfg.RemoteBin = "ssp"
	}
	if !strings.Contains(cfg.Host, ":") {
		cfg.Host += ":22"
	}
	return keepalive, nil
}
