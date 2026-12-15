package llm

import (
	"context"
	"net"
	"net/http"
	"time"
)

// NetworkOptions affects provider HTTP traffic only; database and Telegram clients
// keep their existing resolvers. TLS still verifies the original provider hostname.
type NetworkOptions struct {
	DNSServer string
	ForceIPv4 bool
}

func newProviderHTTPClient(timeoutSecs int, options ...NetworkOptions) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // LLM must bypass system HTTP/SOCKS proxy settings.
	client := &http.Client{Timeout: time.Duration(timeoutSecs) * time.Second, Transport: transport}
	if len(options) == 0 || (options[0].DNSServer == "" && !options[0].ForceIPv4) {
		return client
	}
	opt := options[0]
	dialer := &net.Dialer{Timeout: time.Duration(timeoutSecs) * time.Second, KeepAlive: 30 * time.Second}
	if opt.DNSServer != "" {
		address := opt.DNSServer
		if net.ParseIP(address) != nil {
			address = net.JoinHostPort(address, "53")
		}
		dialer.Resolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			dnsDialer := net.Dialer{Timeout: 5 * time.Second}
			return dnsDialer.DialContext(ctx, network, address)
		}}
	}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if opt.ForceIPv4 && network == "tcp" {
			network = "tcp4"
		}
		return dialer.DialContext(ctx, network, address)
	}
	client.Transport = transport
	return client
}
