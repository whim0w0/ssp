package main

import (
	"bufio"
	"context"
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
)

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
	cfg, keepalive, err := loadClientConfig(*configPath)
	if err != nil {
		return err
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	return interactiveSSH(sshConn, cfg.Listen, cfg.RemoteBin, cfg.Channels, startKeepalive(ctx, sshConn, keepalive))
}
