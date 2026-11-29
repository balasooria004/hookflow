package netguard

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"
)

// ErrBlocked is returned (wrapped) when a connection to a forbidden address
// is attempted. Deliveries failing with it are not retried.
var ErrBlocked = errors.New("destination blocked by network policy")

// ClientOptions configures the delivery HTTP client.
type ClientOptions struct {
	// Timeout bounds the whole request: connect, TLS, send and read headers/body.
	Timeout time.Duration
	// MaxIdleConnsPerHost controls connection reuse per receiver.
	MaxIdleConnsPerHost int
}

// NewHTTPClient returns an HTTP client for outbound webhooks that enforces
// the policy on every connection:
//
//   - The dialer's Control hook runs after DNS resolution, immediately before
//     connect(2), with the concrete IP. Checking there (not only at
//     registration) defeats DNS rebinding and catches every IP of a
//     multi-address host.
//   - Redirects are never followed: a 302 to http://169.254.169.254 would
//     otherwise bypass validation. The 3xx response is returned as is.
//   - Proxy settings from the environment are ignored, so traffic cannot be
//     routed through an unexpected intermediary.
func (p Policy) NewHTTPClient(opts ClientOptions) *http.Client {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
		Control: func(network, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return fmt.Errorf("%w: %s", ErrBlocked, address)
			}
			ip, err := netip.ParseAddr(host)
			if err != nil || !p.IsAllowed(ip) {
				return fmt.Errorf("%w: %s", ErrBlocked, host)
			}
			return nil
		},
	}
	idle := opts.MaxIdleConnsPerHost
	if idle <= 0 {
		idle = 10
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: opts.Timeout,
		ExpectContinueTimeout: time.Second,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   idle,
		IdleConnTimeout:       90 * time.Second,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   opts.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
