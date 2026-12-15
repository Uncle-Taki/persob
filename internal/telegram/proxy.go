package telegram

import (
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/gotd/td/telegram/dcs"
	"golang.org/x/net/proxy"
)

// Explicit Telegram-only SOCKS configuration; never falls back to a direct dial.
func telegramProxyDialer(raw string) (dcs.DialFunc, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid Telegram proxy URL")
	}
	network, address := "tcp", u.Host
	var auth *proxy.Auth
	switch u.Scheme {
	case "socks5", "socks5h":
		if u.Hostname() == "" {
			return nil, fmt.Errorf("Telegram proxy host is required")
		}
		if u.Port() == "" {
			address = net.JoinHostPort(u.Hostname(), "1080")
		}
		if u.User != nil {
			password, _ := u.User.Password()
			auth = &proxy.Auth{User: u.User.Username(), Password: password}
		}
	case "socks5+unix":
		network, address = "unix", u.Path
		if address == "" || u.Host != "" || u.User != nil {
			return nil, fmt.Errorf("Telegram proxy requires an absolute Unix socket path")
		}
	default:
		return nil, fmt.Errorf("Telegram proxy requires socks5, socks5h or socks5+unix")
	}
	d, err := proxy.SOCKS5(network, address, auth, &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("unable to configure Telegram SOCKS proxy")
	}
	contextual, ok := d.(proxy.ContextDialer)
	if !ok {
		return nil, fmt.Errorf("Telegram proxy does not support cancellation")
	}
	return contextual.DialContext, nil
}

func telegramProxyResolver(raw string) (dcs.Resolver, error) {
	if raw == "" {
		return nil, nil
	}
	dial, err := telegramProxyDialer(raw)
	if err != nil {
		return nil, err
	}
	return dcs.Plain(dcs.PlainOptions{Dial: dial}), nil
}
