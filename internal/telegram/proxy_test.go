package telegram

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/proxybridge"
)

func TestProxyUsesSOCKSAndPrivateRelay(t *testing.T) {
	for _, unix := range []bool{false, true} {
		t.Run(fmt.Sprint("unix=", unix), func(t *testing.T) {
			server, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			destination := make(chan string, 1)
			go func() {
				c, err := server.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				c.SetDeadline(time.Now().Add(3 * time.Second))
				greeting := make([]byte, 3)
				if _, err := io.ReadFull(c, greeting); err != nil {
					return
				}
				if greeting[0] != 5 || greeting[1] != 1 || greeting[2] != 0 {
					return
				}
				c.Write([]byte{5, 0})
				header := make([]byte, 4)
				if _, err := io.ReadFull(c, header); err != nil {
					return
				}
				var host string
				switch header[3] {
				case 1:
					address := make([]byte, 4)
					io.ReadFull(c, address)
					host = net.IP(address).String()
				case 3:
					length := make([]byte, 1)
					io.ReadFull(c, length)
					address := make([]byte, int(length[0]))
					io.ReadFull(c, address)
					host = string(address)
				default:
					return
				}
				port := make([]byte, 2)
				io.ReadFull(c, port)
				destination <- fmt.Sprintf("%s:%d", host, int(port[0])*256+int(port[1]))
				c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0})
				io.Copy(c, c)
			}()
			raw := "socks5://" + server.Addr().String()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if unix {
				socket := filepath.Join(t.TempDir(), "socks.sock")
				done := make(chan error, 1)
				go func() { done <- proxybridge.Run(ctx, socket, server.Addr().String()) }()
				// Wait for the socket without opening an extra SOCKS connection.
				for until := time.Now().Add(time.Second); time.Now().Before(until); {
					if _, err := os.Stat(socket); err == nil {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				raw = "socks5+unix://" + socket
				defer func() {
					cancel()
					select {
					case err := <-done:
						if err != nil {
							t.Error(err)
						}
					case <-time.After(time.Second):
						t.Error("relay shutdown timeout")
					}
				}()
			}
			dial, err := telegramProxyDialer(raw)
			if err != nil {
				t.Fatal(err)
			}
			c, err := dial(ctx, "tcp", "149.154.167.50:443")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(time.Second))
			c.Write([]byte("MTProto"))
			data := make([]byte, 7)
			if _, err := io.ReadFull(c, data); err != nil || string(data) != "MTProto" {
				t.Fatalf("data=%q err=%v", data, err)
			}
			if got := <-destination; got != "149.154.167.50:443" {
				t.Fatalf("destination=%s", got)
			}
		})
	}
}

func TestProxyFailureDoesNotDialDirectly(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	dial, err := telegramProxyDialer("socks5://" + address)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if conn, err := dial(ctx, "tcp", "149.154.167.50:443"); err == nil {
		conn.Close()
		t.Fatal("proxy failure unexpectedly succeeded")
	}
}
