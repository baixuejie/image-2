package callback

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// ErrInvalidCallbackURL is returned for any URL that fails scheme, host, or
// SSRF-range checks. Callers compare with errors.Is.
var ErrInvalidCallbackURL = errors.New("invalid_callback_url")

// Validator enforces the SSRF policy for outgoing callback URLs.
// resolver is injectable so tests don't hit real DNS.
type Validator struct {
	resolver func(host string) ([]net.IP, error)
}

// NewValidator returns a Validator backed by net.LookupIP.
func NewValidator() *Validator {
	return &Validator{resolver: net.LookupIP}
}

var blockedCIDRs = func() []*net.IPNet {
	cidrs := []string{
		"10.0.0.0/8",
		"172.16.0.0/12",
		"192.168.0.0/16",
		"127.0.0.0/8",
		"169.254.0.0/16",
		"0.0.0.0/8",
		"::1/128",
		"fc00::/7",
		"fe80::/10",
	}
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, c := range cidrs {
		_, n, err := net.ParseCIDR(c)
		if err != nil {
			panic("urlguard: bad CIDR " + c + ": " + err.Error())
		}
		out = append(out, n)
	}
	return out
}()

func ipBlocked(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsUnspecified() || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsInterfaceLocalMulticast() {
		return true
	}
	for _, n := range blockedCIDRs {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// Validate rejects:
//   - non-http/https schemes
//   - empty host
//   - bare IP literals in private/loopback/link-local ranges
//   - hostnames whose A/AAAA records resolve to any blocked IP
func (v *Validator) Validate(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrInvalidCallbackURL, err.Error())
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: scheme %q not allowed", ErrInvalidCallbackURL, u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("%w: empty host", ErrInvalidCallbackURL)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ipBlocked(ip) {
			return fmt.Errorf("%w: ip %s in blocked range", ErrInvalidCallbackURL, ip)
		}
		return nil
	}
	resolver := v.resolver
	if resolver == nil {
		resolver = net.LookupIP
	}
	ips, err := resolver(host)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", host, err)
	}
	if len(ips) == 0 {
		return fmt.Errorf("%w: no addresses for host %s", ErrInvalidCallbackURL, host)
	}
	for _, ip := range ips {
		if ipBlocked(ip) {
			return fmt.Errorf("%w: %s resolves to blocked %s", ErrInvalidCallbackURL, host, ip)
		}
	}
	return nil
}
