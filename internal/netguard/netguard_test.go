package netguard

import (
	"context"
	"errors"
	"net/netip"
	"testing"
)

type fakeResolver map[string][]string

func (f fakeResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	ips, ok := f[host]
	if !ok {
		return nil, errors.New("no such host")
	}
	out := make([]netip.Addr, len(ips))
	for i, s := range ips {
		out[i] = netip.MustParseAddr(s)
	}
	return out, nil
}

func TestIsAllowed(t *testing.T) {
	p := Policy{}
	blocked := []string{
		"127.0.0.1", "127.255.0.1", "10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.1",
		"169.254.169.254", "100.64.0.1", "0.0.0.0", "224.0.0.1", "255.255.255.255",
		"::1", "::", "fe80::1", "fc00::1", "fd12:3456::1", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
		"64:ff9b::7f00:1", "2002:7f00:1::", "ff02::1",
	}
	allowed := []string{"93.184.215.14", "8.8.8.8", "172.32.0.1", "2606:4700:4700::1111"}
	for _, s := range blocked {
		if p.IsAllowed(netip.MustParseAddr(s)) {
			t.Errorf("%s should be blocked", s)
		}
	}
	for _, s := range allowed {
		if !p.IsAllowed(netip.MustParseAddr(s)) {
			t.Errorf("%s should be allowed", s)
		}
	}
	if p.IsAllowed(netip.Addr{}) {
		t.Error("invalid address must be blocked")
	}
}

func TestAllowedCIDRsOverrideBlockList(t *testing.T) {
	p := Policy{AllowedCIDRs: []netip.Prefix{netip.MustParsePrefix("172.16.0.0/12")}}
	if !p.IsAllowed(netip.MustParseAddr("172.18.0.5")) {
		t.Fatal("allow-listed private address rejected")
	}
	if p.IsAllowed(netip.MustParseAddr("127.0.0.1")) {
		t.Fatal("allow list must not open other ranges")
	}
}

func TestValidateURL(t *testing.T) {
	r := fakeResolver{
		"inventory.example.com": {"93.184.215.14"},
		"rebind.example.com":    {"93.184.215.14", "127.0.0.1"},
		"internal.example.com":  {"10.0.0.7"},
		"metadata.example.com":  {"169.254.169.254"},
		"receiver":              {"172.18.0.9"},
	}
	strict := Policy{}
	dev := Policy{AllowInsecureHTTP: true, AllowedCIDRs: []netip.Prefix{netip.MustParsePrefix("172.16.0.0/12")}}

	cases := []struct {
		name   string
		policy Policy
		url    string
		ok     bool
	}{
		{"public https", strict, "https://inventory.example.com/hooks?x=1", true},
		{"public https with port", strict, "https://inventory.example.com:8443/hooks", true},
		{"public IP literal", strict, "https://93.184.215.14/hooks", true},
		{"http rejected by default", strict, "http://inventory.example.com/hooks", false},
		{"ftp rejected", strict, "ftp://inventory.example.com/", false},
		{"relative URL", strict, "/hooks", false},
		{"credentials", strict, "https://user:pass@inventory.example.com/", false},
		{"fragment", strict, "https://inventory.example.com/#frag", false},
		{"loopback literal", strict, "https://127.0.0.1/", false},
		{"ipv6 loopback", strict, "https://[::1]/", false},
		{"mapped loopback", strict, "https://[::ffff:127.0.0.1]/", false},
		{"metadata literal", strict, "https://169.254.169.254/latest/meta-data", false},
		{"metadata by name", strict, "https://metadata.example.com/", false},
		{"private by name", strict, "https://internal.example.com/", false},
		{"mixed public and loopback", strict, "https://rebind.example.com/", false},
		{"decimal IP", strict, "https://2130706433/", false},
		{"hex IP", strict, "https://0x7f.0x0.0x0.0x1/", false},
		{"unresolvable", strict, "https://nope.example.com/", false},
		{"empty", strict, "", false},
		{"dev http to docker receiver", dev, "http://receiver:8080/hooks", true},
		{"dev still blocks loopback", dev, "http://127.0.0.1:8080/", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.policy.ValidateURL(context.Background(), tc.url, r)
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok {
				if err == nil {
					t.Fatal("expected rejection")
				}
				if !IsURLError(err) {
					t.Fatalf("error %v is not a user-facing URLError", err)
				}
			}
		})
	}
}
