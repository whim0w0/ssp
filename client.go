package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
	"golang.org/x/term"
	"gopkg.in/yaml.v3"
)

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

// runClient accepts only -c for client configuration and starts the SSH workflow.
func runClient(args []string) error {
	fs := flag.NewFlagSet("ssp", flag.ContinueOnError)
	configPath := fs.String("c", "config.yaml", "YAML configuration file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments; usage: ssp -c config.yaml")
	}
	data, err := os.ReadFile(*configPath)
	if err != nil {
		return fmt.Errorf("read config %s: %w", *configPath, err)
	}
	cfg := defaultClientConfig()
	if err = yaml.Unmarshal(data, &cfg); err != nil {
		return fmt.Errorf("parse config %s: %w", *configPath, err)
	}
	if cfg.Host == "" || cfg.User == "" {
		return errors.New("config must specify host and user")
	}
	keepalive, err := time.ParseDuration(cfg.Keepalive)
	if err != nil || keepalive < 0 {
		return errors.New("keepalive must be 0 or a positive duration such as 30s")
	}
	if cfg.Channels < 1 || cfg.Channels > 256 {
		return errors.New("channels must be between 1 and 256")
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

	var auth []ssh.AuthMethod
	var password []byte
	if !cfg.Password {
		if _, e := os.Stat(cfg.Key); e == nil {
			signer, e := loadSigner(cfg.Key)
			if e != nil {
				return e
			}
			auth = append(auth, ssh.PublicKeys(signer))
		} else if os.IsNotExist(e) {
			cfg.Password = true
		} else {
			return e
		}
	}
	if cfg.Password {
		fmt.Printf("SSH password for %s@%s: ", cfg.User, hostWithoutPort(cfg.Host))
		password, err = term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Println()
		if err != nil {
			return fmt.Errorf("read password: %w", err)
		}
		auth = append(auth, ssh.Password(string(password)), ssh.KeyboardInteractive(func(name, instructions string, questions []string, echos []bool) ([]string, error) {
			if name != "" {
				fmt.Fprintln(os.Stderr, name)
			}
			if instructions != "" {
				fmt.Fprintln(os.Stderr, instructions)
			}
			answers := make([]string, len(questions))
			for i, q := range questions {
				if strings.Contains(strings.ToLower(q), "password") && len(password) > 0 {
					answers[i] = string(password)
					continue
				}
				fmt.Fprint(os.Stderr, q)
				if i < len(echos) && echos[i] {
					line, e := bufio.NewReader(os.Stdin).ReadString('\n')
					if e != nil {
						return nil, e
					}
					answers[i] = strings.TrimRight(line, "\r\n")
				} else {
					var response []byte
					response, err = term.ReadPassword(int(os.Stdin.Fd()))
					answers[i] = string(response)
					fmt.Fprintln(os.Stderr)
					if err != nil {
						return nil, err
					}
				}
			}
			return answers, nil
		}))
	}
	knownHosts := filepath.Join(os.Getenv("HOME"), ".ssh", "known_hosts")
	var hostKeyCallback ssh.HostKeyCallback
	if cfg.TrustHostKey {
		hostKeyCallback = ssh.InsecureIgnoreHostKey()
	} else {
		hostKeyCallback, err = knownhosts.New(knownHosts)
		if err != nil {
			return fmt.Errorf("read known_hosts (%s): %w", knownHosts, err)
		}
	}
	sshCfg := &ssh.ClientConfig{User: cfg.User, Auth: auth, HostKeyCallback: hostKeyCallback, Timeout: 15 * time.Second}
	sshConn, err := dialSSH(cfg.Host, sshCfg, cfg.SOCKS5, keepalive)
	if err != nil {
		return fmt.Errorf("SSH connection failed: %w", err)
	}
	defer sshConn.Close()
	for i := range password {
		password[i] = 0
	}
	return interactiveSSH(sshConn, cfg.Listen, cfg.RemoteBin, cfg.Channels, startKeepalive(sshConn, keepalive))
}
