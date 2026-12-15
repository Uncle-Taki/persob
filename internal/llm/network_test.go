package llm

import (
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestProviderCustomDNSResolvesPrivateNameOverIPv4(t *testing.T) {
	dns, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dns.Close() })
	var lookups atomic.Int32
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, err := dns.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < 17 {
				continue
			}
			q := append([]byte(nil), buf[:n]...)
			end := 12
			for end < len(q) && q[end] != 0 {
				end += int(q[end]) + 1
			}
			end += 5
			if end > len(q) {
				continue
			}
			typ := binary.BigEndian.Uint16(q[end-4 : end-2])
			response := append([]byte(nil), q[:end]...)
			binary.BigEndian.PutUint16(response[2:4], 0x8180)
			binary.BigEndian.PutUint16(response[4:6], 1)
			binary.BigEndian.PutUint16(response[6:8], 0)
			binary.BigEndian.PutUint16(response[8:10], 0)
			binary.BigEndian.PutUint16(response[10:12], 0)
			if typ == 1 {
				lookups.Add(1)
				binary.BigEndian.PutUint16(response[6:8], 1)
				response = append(response, 0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 30, 0, 4, 127, 0, 0, 1)
			}
			dns.WriteTo(response, addr)
		}
	}()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Host, "private-provider.test:") {
			t.Errorf("lost hostname: %s", r.Host)
		}
		io.WriteString(w, "resolved")
	}))
	defer server.Close()
	_, port, _ := net.SplitHostPort(server.Listener.Addr().String())
	client := newProviderHTTPClient(3, NetworkOptions{DNSServer: dns.LocalAddr().String(), ForceIPv4: true})
	if client.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("LLM must not inherit an environment proxy")
	}
	response, err := client.Get("http://private-provider.test:" + port)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if string(body) != "resolved" || lookups.Load() == 0 {
		t.Fatalf("body=%q DNS lookups=%d", body, lookups.Load())
	}
}

func TestProviderIPv4KeepsTLSVerification(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	client := newProviderHTTPClient(3, NetworkOptions{ForceIPv4: true})
	response, err := client.Get(server.URL)
	if response != nil {
		response.Body.Close()
	}
	if err == nil {
		t.Fatal("untrusted TLS certificate was accepted")
	}
}

func TestProviderBypassesProxyWithoutNetworkOverrides(t *testing.T) {
	client := newProviderHTTPClient(3)
	transport, ok := client.Transport.(*http.Transport)
	if !ok || transport.Proxy != nil {
		t.Fatal("LLM must use a direct transport")
	}
	if http.DefaultTransport.(*http.Transport).Proxy == nil {
		t.Fatal("global HTTP proxy behavior was modified")
	}
}
