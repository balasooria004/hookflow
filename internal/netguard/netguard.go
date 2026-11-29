// Package netguard decides which network destinations HookFlow may send
// webhooks to. It is the SSRF (server-side request forgery) defence.
//
// Validation happens twice:
//  1. At endpoint registration (ValidateURL): the URL is parsed, the host is
//     resolved and every resolved address must be public.
//  2. At delivery time (Phase 3): the HTTP client's dialer checks the address
//     it is actually connecting to, using the same IsAllowed policy. This
//     defeats DNS rebinding, where a hostname resolves to a public address at
//     registration and to 127.0.0.1 or 169.254.169.254 later.
package netguard

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

// blockedPrefixes are never valid destinations unless explicitly allowed.
var blockedPrefixes = mustPrefixes(
	// IPv4
	"0.0.0.0/8",       // "this network"
	"10.0.0.0/8",      // private
	"100.64.0.0/10",   // carrier-grade NAT
	"127.0.0.0/8",     // loopback
	"169.254.0.0/16",  // link-local, includes cloud metadata 169.254.169.254
	"172.16.0.0/12",   // private
	"192.0.0.0/24",    // IETF protocol assignments
	"192.0.2.0/24",    // TEST-NET-1
	"192.88.99.0/24",  // 6to4 relay anycast
	"192.168.0.0/16",  // private
	"198.18.0.0/15",   // benchmarking
	"198.51.100.0/24", // TEST-NET-2
	"203.0.113.0/24",  // TEST-NET-3
	"224.0.0.0/4",     // multicast
	"240.0.0.0/4",     // reserved, includes broadcast
	// IPv6
	"::/128",         // unspecified
	"::1/128",        // loopback
	"64:ff9b::/96",   // NAT64 (can embed private IPv4)
	"64:ff9b:1::/48", // local-use NAT64
	"100::/64",       // discard
	"2001::/32",      // Teredo (can embed IPv4)
	"2001:db8::/32",  // documentation
	"2002::/16",      // 6to4 (can embed IPv4)
	"fc00::/7",       // unique local
	"fe80::/10",      // link-local
	"ff00::/8",       // multicast
)

func mustPrefixes(ss ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(ss))
	for i, s := range ss {
		out[i] = netip.MustParsePrefix(s)
	}
	return out
}

// Policy is the destination policy.
type Policy struct {
	// AllowedCIDRs are exceptions to the block list (e.g. a Docker network in
	// local development). They should be empty in production.
	AllowedCIDRs []netip.Prefix
	// AllowInsecureHTTP permits the http scheme (local development only).
	AllowInsecureHTTP bool
}

// IsAllowed reports whether ip is an acceptable destination.
func (p Policy) IsAllowed(ip netip.Addr) bool {
	if !ip.IsValid() {
		return false
	}
	ip = ip.Unmap().WithZone("") // ::ffff:127.0.0.1 is 127.0.0.1
	for _, a := range p.AllowedCIDRs {
		if a.Contains(ip) {
			return true
		}
	}
	for _, b := range blockedPrefixes {
		if b.Contains(ip) {
			return false
		}
	}
	return true
}

// Resolver resolves hostnames. *net.Resolver satisfies it; tests use a fake.
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// URLError is a client-facing validation problem with a destination URL.
type URLError struct{ Issue string }

func (e *URLError) Error() string { return e.Issue }

func invalid(format string, args ...any) error {
	return &URLError{Issue: fmt.Sprintf(format, args...)}
}

// MaxURLLength bounds endpoint URLs (matches the DB constraint).
const MaxURLLength = 2048

// ValidateURL checks that raw is an acceptable webhook destination and
// returns the parsed URL. Errors of type *URLError are safe to show to users.
func (p Policy) ValidateURL(ctx context.Context, raw string, r Resolver) (*url.URL, error) {
	if len(raw) == 0 || len(raw) > MaxURLLength {
		return nil, invalid("must be between 1 and %d characters", MaxURLLength)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, invalid("is not a valid URL")
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !p.AllowInsecureHTTP {
			return nil, invalid("must use https")
		}
	default:
		return nil, invalid("must use https")
	}
	if u.Opaque != "" || u.Host == "" {
		return nil, invalid("must be an absolute URL with a host")
	}
	if u.User != nil {
		return nil, invalid("must not contain credentials")
	}
	if u.Fragment != "" {
		return nil, invalid("must not contain a fragment")
	}

	host := strings.ToLower(u.Hostname())
	if host == "" {
		return nil, invalid("must include a host name")
	}

	// IP literal: check it directly.
	if ip, err := netip.ParseAddr(host); err == nil {
		if !p.IsAllowed(ip) {
			return nil, invalid("points to a private, loopback or otherwise non-public address")
		}
		return u, nil
	}
	// Reject numeric forms that some resolvers interpret as IPs
	// (http://2130706433/, http://0x7f.1/) instead of guessing their meaning.
	if looksNumeric(host) {
		return nil, invalid("uses an ambiguous numeric host; use a dotted-quad IP or a host name")
	}

	lookupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	addrs, err := r.LookupNetIP(lookupCtx, "ip", host)
	if err != nil || len(addrs) == 0 {
		return nil, invalid("host could not be resolved")
	}
	// Every address must be allowed: a resolver may return a mix, and the
	// dialer could pick any of them.
	for _, a := range addrs {
		if !p.IsAllowed(a) {
			return nil, invalid("resolves to a private, loopback or otherwise non-public address")
		}
	}
	return u, nil
}

// looksNumeric reports whether every label is a decimal, octal or hex number.
func looksNumeric(host string) bool {
	for _, label := range strings.Split(host, ".") {
		if label == "" {
			return false
		}
		l := strings.TrimPrefix(label, "0x")
		if l == "" {
			return false
		}
		for _, c := range l {
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' && strings.HasPrefix(label, "0x")) {
				return false
			}
		}
	}
	return true
}

// IsURLError reports whether err is a user-facing URL validation error.
func IsURLError(err error) bool {
	var ue *URLError
	return errors.As(err, &ue)
}
