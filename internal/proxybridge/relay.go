// Package proxybridge exposes a host-loopback proxy through a private Unix socket.
package proxybridge

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"
)

func Run(ctx context.Context, socket, target string) error {
	if err := os.MkdirAll(filepath.Dir(socket), 0700); err != nil {
		return err
	}
	if st, err := os.Lstat(socket); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("proxy socket path is not a socket")
		}
		if active, err := net.DialTimeout("unix", socket, time.Second); err == nil {
			active.Close()
			return fmt.Errorf("proxy relay is already running")
		}
		if err := os.Remove(socket); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(socket, 0600); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	var workers sync.WaitGroup
	defer workers.Wait()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		workers.Add(1)
		go func() { defer workers.Done(); forward(ctx, conn, target) }()
	}
}

func forward(ctx context.Context, incoming net.Conn, target string) {
	defer incoming.Close()
	dialer := net.Dialer{Timeout: 5 * time.Second}
	outgoing, err := dialer.DialContext(ctx, "tcp", target)
	if err != nil {
		return
	}
	defer outgoing.Close()
	stop := context.AfterFunc(ctx, func() { incoming.Close(); outgoing.Close() })
	defer stop()
	done := make(chan struct{})
	go func() {
		io.Copy(outgoing, incoming)
		if tcp, ok := outgoing.(*net.TCPConn); ok {
			tcp.CloseWrite()
		}
		close(done)
	}()
	io.Copy(incoming, outgoing)
	incoming.Close()
	outgoing.Close()
	<-done
}
