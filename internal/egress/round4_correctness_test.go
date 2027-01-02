package egress

import (
	"context"
	"net"
	"net/netip"
	"testing"
)

type round4StubResolver struct {
	addrs []net.IPAddr
	err   error
}

func (s round4StubResolver) LookupIPAddr(context.Context, string) ([]net.IPAddr, error) {
	return s.addrs, s.err
}

func TestRound4CheckIPAndDialContextHardening(t *testing.T) {
	p := Policy{AllowLoopback: true}

	// RFC 2765 SIIT, deprecated IPv4-compatible, site-local, and 6to4 relay must be blocked.
	for _, raw := range []string{
		"::ffff:0:169.254.169.254",
		"::169.254.169.254",
		"fec0::1",
		"192.88.99.1",
	} {
		if err := p.CheckIP(netip.MustParseAddr(raw), true); err == nil {
			t.Fatalf("expected CheckIP(%s) to be blocked even with allowPrivate=true", raw)
		}
	}

	// ::1 must still honor AllowLoopback=true (and fail when AllowLoopback=false).
	if err := p.CheckIP(netip.MustParseAddr("::1"), false); err != nil {
		t.Fatalf("expected ::1 allowed when AllowLoopback=true, got %v", err)
	}
	if err := (Policy{AllowLoopback: false}).CheckIP(netip.MustParseAddr("::1"), true); err == nil {
		t.Fatalf("expected ::1 blocked when AllowLoopback=false")
	}

	// Zoned IPv4-mapped IPv6 literal must NOT have its zone stripped before CheckIP.
	dial := (Policy{}).DialContext(false)
	if _, err := dial(t.Context(), "tcp", "[::ffff:93.184.216.34%eth0]:443"); err == nil {
		t.Fatalf("expected zoned IPv4-mapped IPv6 literal to be rejected")
	}

	// Zoned resolver result for IPv4-mapped IPv6 and malformed IP slice must fail closed.
	dialZoned := (Policy{
		Resolver: round4StubResolver{addrs: []net.IPAddr{{IP: net.ParseIP("93.184.216.34"), Zone: "eth0"}}},
	}).DialContext(false)
	if _, err := dialZoned(t.Context(), "tcp", "example.com:443"); err == nil {
		t.Fatalf("expected zoned resolved IPv4-mapped IPv6 to be rejected")
	}

	dialBadSlice := (Policy{
		Resolver: round4StubResolver{addrs: []net.IPAddr{
			{IP: net.IP{1, 2, 3}}, // invalid 3-byte IP
			{IP: net.ParseIP("93.184.216.34")},
		}},
	}).DialContext(false)
	if _, err := dialBadSlice(t.Context(), "tcp", "example.com:443"); err == nil {
		t.Fatalf("expected malformed resolver IP entry to fail closed")
	}
}
