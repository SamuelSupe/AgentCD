package egress

import (
	"context"
	"net"
	"net/netip"
	"testing"
)

type stubResolver struct {
	ips []net.IPAddr
	err error
}

func (s stubResolver) LookupIPAddr(context.Context, string) ([]net.IPAddr, error) {
	return s.ips, s.err
}

func TestCheckIPBlocksMetadataAndPrivate(t *testing.T) {
	p := Policy{
		BlockedIPs:      []netip.Addr{netip.MustParseAddr("198.51.100.77")},
		BlockedPrefixes: []netip.Prefix{netip.MustParsePrefix("198.19.0.0/16")},
	}
	alwaysBlocked := []string{
		"0.0.0.0",
		"0.1.2.3",
		"169.254.169.254",
		"fe80::1",
		"fd00:ec2::254",
		"100.100.100.200",
		"255.255.255.255",
		"240.0.0.1",
		"64:ff9b::1",
		"100::1",
		"2001::1",
		"2002::1",
		"198.51.100.77",
		"198.19.5.6",
	}
	for _, raw := range alwaysBlocked {
		ip := netip.MustParseAddr(raw)
		if err := p.CheckIP(ip, false); err == nil {
			t.Fatalf("expected %s to be blocked (allowPrivate=false)", raw)
		}
		if err := p.CheckIP(ip, true); err == nil {
			t.Fatalf("expected %s to be blocked (allowPrivate=true)", raw)
		}
	}

	privateIPs := []string{"10.0.0.1", "172.16.0.5", "192.168.1.10", "100.64.1.2", "fc00::1", "198.51.100.10"}
	for _, raw := range privateIPs {
		ip := netip.MustParseAddr(raw)
		if err := p.CheckIP(ip, false); err == nil {
			t.Fatalf("expected private %s to be blocked when allowPrivate=false", raw)
		}
		if err := p.CheckIP(ip, true); err != nil {
			t.Fatalf("expected private %s to be allowed when allowPrivate=true, got %v", raw, err)
		}
	}

	if err := p.CheckIP(netip.MustParseAddr("127.0.0.1"), true); err == nil {
		t.Fatalf("expected loopback to be blocked when AllowLoopback=false")
	}
	p.AllowLoopback = true
	if err := p.CheckIP(netip.MustParseAddr("127.0.0.1"), true); err != nil {
		t.Fatalf("expected loopback allowed with AllowLoopback=true, got %v", err)
	}
	if err := p.CheckIP(netip.MustParseAddr("93.184.216.34"), false); err != nil {
		t.Fatalf("expected public IP allowed, got %v", err)
	}
}

func TestHostMatchingAndValidation(t *testing.T) {
	if !ValidHostPattern("hooks.slack.com") || !ValidHostPattern(".example.org") {
		t.Fatalf("expected valid host patterns")
	}
	for _, bad := range []string{"", ".com", "https://a.b", "a/b", "a:443", "a..b"} {
		if ValidHostPattern(bad) {
			t.Fatalf("expected %q to be rejected", bad)
		}
	}
	list := []string{"hooks.slack.com", ".corp.example.com"}
	if !HostMatchesList("HOOKS.SLACK.COM.", list) || !HostMatchesList("bot.corp.example.com", list) {
		t.Fatalf("expected host match")
	}
	if HostMatchesList("corp.example.com", list) || HostMatchesList("evilhooks.slack.com", list) {
		t.Fatalf("unexpected host match")
	}
}

func TestDialContextRejectsMixedPublicAndPrivateDNS(t *testing.T) {
	p := Policy{
		Resolver: stubResolver{ips: []net.IPAddr{
			{IP: net.ParseIP("93.184.216.34")},
			{IP: net.ParseIP("169.254.169.254")},
		}},
	}
	dial := p.DialContext(true)
	if _, err := dial(t.Context(), "tcp", "mixed.example.com:443"); err == nil {
		t.Fatalf("expected mixed DNS response containing IMDS to fail before dialing")
	}
}
