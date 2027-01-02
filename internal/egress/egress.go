// Package egress implements SSRF- and DNS-rebinding-safe outbound dialing,
// host pattern matching, and IP/metadata blocklist enforcement shared by
// notification delivery and OCI registry clients.
package egress

import (
	"cmp"
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"time"

	"agentcd/internal/workflow"
)

var (
	// Non-link-local cloud metadata endpoints (169.254.169.254 / fe80::/10 are
	// already rejected unconditionally by IsLinkLocalUnicast).
	awsIPv6IMDS          = netip.MustParseAddr("fd00:ec2::254")
	alibabaIPv4IMDS      = netip.MustParseAddr("100.100.100.200")
	ipv4Broadcast        = netip.MustParseAddr("255.255.255.255")
	cgnatPrefix          = netip.MustParsePrefix("100.64.0.0/10")
	ipv4CompatiblePrefix = netip.MustParsePrefix("::/96")

	alwaysBlockedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("240.0.0.0/4"),
		netip.MustParsePrefix("192.88.99.0/24"),
		netip.MustParsePrefix("::ffff:0:0:0/96"),
		netip.MustParsePrefix("64:ff9b::/96"),
		netip.MustParsePrefix("64:ff9b:1::/48"),
		netip.MustParsePrefix("100::/64"),
		netip.MustParsePrefix("2001::/32"),
		netip.MustParsePrefix("2002::/16"),
		netip.MustParsePrefix("fec0::/10"),
	}
	privateSpecialPrefixes = []netip.Prefix{
		netip.MustParsePrefix("192.0.0.0/24"),
		netip.MustParsePrefix("192.0.2.0/24"),
		netip.MustParsePrefix("198.18.0.0/15"),
		netip.MustParsePrefix("198.51.100.0/24"),
		netip.MustParsePrefix("203.0.113.0/24"),
		netip.MustParsePrefix("2001:db8::/32"),
	}
)

// IPResolver resolves hostnames to IP addresses prior to egress dial validation.
type IPResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// Policy enforces outbound host and IP restrictions before opening TCP connections.
type Policy struct {
	AllowedHosts    []string
	BlockedIPs      []netip.Addr
	BlockedPrefixes []netip.Prefix
	AllowLoopback   bool
	Resolver        IPResolver
}

// DefaultBlockedIPs returns control-plane addresses (API Server and local Pod IP)
// that must never be reached via outbound webhooks or registry redirects.
func DefaultBlockedIPs(podIP string) []netip.Addr {
	var blocked []netip.Addr
	for _, raw := range []string{os.Getenv("KUBERNETES_SERVICE_HOST"), podIP} {
		if ip, err := netip.ParseAddr(strings.TrimSpace(raw)); err == nil {
			ip = ip.Unmap()
			if !slices.Contains(blocked, ip) {
				blocked = append(blocked, ip)
			}
		}
	}
	return blocked
}

// NewPolicy builds a Policy blocking local control-plane IPs and normalizing allowed hosts.
func NewPolicy(podIP string, allowedHosts []string) Policy {
	var hosts []string
	for _, h := range allowedHosts {
		if s := strings.ToLower(strings.TrimSpace(h)); s != "" {
			hosts = append(hosts, s)
		}
	}
	return Policy{
		AllowedHosts: hosts,
		BlockedIPs:   DefaultBlockedIPs(podIP),
	}
}

// ValidHostPattern reports whether h is a valid exact domain or leading-dot suffix pattern.
func ValidHostPattern(h string) bool {
	if len(h) == 0 || len(h) > 253 || strings.ContainsAny(h, " \t\r\n/:*@?#\\") {
		return false
	}
	if strings.HasPrefix(h, ".") {
		sub := h[1:]
		return workflow.Subdomain(sub) && strings.Contains(sub, ".")
	}
	return workflow.Subdomain(h)
}

// HostMatchesList reports whether host matches any exact domain or leading-dot suffix in list.
func HostMatchesList(host string, list []string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	for _, pat := range list {
		p := strings.ToLower(strings.TrimSuffix(pat, "."))
		if p == "" {
			continue
		}
		if strings.HasPrefix(p, ".") {
			if strings.HasSuffix(h, p) && len(h) > len(p) {
				return true
			}
		} else if h == p {
			return true
		}
	}
	return false
}

func ipInPrefixes(ip netip.Addr, list []netip.Prefix) bool {
	return slices.ContainsFunc(list, func(p netip.Prefix) bool { return p.Contains(ip) })
}

// CheckIP validates a resolved IP against unconditional blocks, control-plane IPs,
// loopback rules, and private-network restrictions.
func (p Policy) CheckIP(ip netip.Addr, allowPrivate bool) error {
	if !ip.IsValid() || ip.Zone() != "" {
		return errors.New("egress_blocked_ip")
	}
	ip = ip.Unmap()
	if ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() ||
		ip == awsIPv6IMDS || ip == alibabaIPv4IMDS || ip == ipv4Broadcast ||
		(ipv4CompatiblePrefix.Contains(ip) && !ip.IsLoopback()) ||
		ipInPrefixes(ip, alwaysBlockedPrefixes) || ipInPrefixes(ip, p.BlockedPrefixes) {
		return errors.New("egress_blocked_ip")
	}
	if ip.Is4() && ip.As4()[0] == 0 {
		return errors.New("egress_blocked_ip")
	}
	if slices.Contains(p.BlockedIPs, ip) {
		return errors.New("egress_blocked_control_plane")
	}
	if ip.IsLoopback() && !p.AllowLoopback {
		return errors.New("egress_blocked_loopback")
	}
	if !allowPrivate && (ip.IsPrivate() || cgnatPrefix.Contains(ip) || ipInPrefixes(ip, privateSpecialPrefixes) || (ip.IsLoopback() && !p.AllowLoopback)) {
		return errors.New("egress_blocked_private")
	}
	return nil
}

// DialContext returns a net.Dialer DialContext function that validates EVERY
// resolved IP against Policy before opening any socket (defeating DNS rebinding
// and mixed public/private A/AAAA records).
func (p Policy) DialContext(allowPrivate bool) func(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
	resolver := p.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, errors.New("egress_invalid_addr")
		}
		var ips []netip.Addr
		if parsed, perr := netip.ParseAddr(host); perr == nil {
			ips = []netip.Addr{parsed}
		} else {
			resolved, lerr := resolver.LookupIPAddr(ctx, host)
			if lerr != nil || len(resolved) == 0 {
				return nil, errors.New("egress_dns_failed")
			}
			ips = make([]netip.Addr, 0, len(resolved))
			for _, r := range resolved {
				addrIP, ok := netip.AddrFromSlice(r.IP)
				if !ok {
					return nil, errors.New("egress_blocked_ip")
				}
				if r.Zone != "" {
					addrIP = addrIP.WithZone(r.Zone)
				}
				ips = append(ips, addrIP)
			}
			if len(ips) == 0 {
				return nil, errors.New("egress_dns_failed")
			}
		}
		for _, ip := range ips {
			if err := p.CheckIP(ip, allowPrivate); err != nil {
				return nil, err
			}
		}
		var lastErr error
		for _, ip := range ips {
			conn, derr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
			if derr == nil {
				return conn, nil
			}
			lastErr = derr
		}
		return nil, cmp.Or(lastErr, errors.New("egress_dial_failed"))
	}
}
