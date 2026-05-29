package callback

import (
	"errors"
	"net"
	"strings"
	"testing"
)

func fakeResolver(m map[string][]net.IP) func(host string) ([]net.IP, error) {
	return func(host string) ([]net.IP, error) {
		if ips, ok := m[host]; ok {
			return ips, nil
		}
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
}

func TestValidator_RejectsBadScheme(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	for _, raw := range []string{
		"ftp://example.com/cb",
		"file:///etc/passwd",
		"javascript:alert(1)",
		"gopher://x/",
	} {
		if err := v.Validate(raw); !errors.Is(err, ErrInvalidCallbackURL) {
			t.Errorf("Validate(%q) err=%v, want ErrInvalidCallbackURL", raw, err)
		}
	}
}

func TestValidator_RejectsEmptyHost(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	if err := v.Validate("https:///path"); !errors.Is(err, ErrInvalidCallbackURL) {
		t.Fatalf("err=%v, want ErrInvalidCallbackURL", err)
	}
}

func TestValidator_RejectsBareIPLiterals(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	for _, raw := range []string{
		"http://10.0.0.5/cb",
		"http://172.16.5.4/cb",
		"http://192.168.1.1/cb",
		"http://127.0.0.1/cb",
		"http://169.254.169.254/cb",
		"http://[::1]/cb",
		"http://[fc00::1]/cb",
		"http://[fe80::1]/cb",
		"http://0.0.0.0/cb",
	} {
		if err := v.Validate(raw); !errors.Is(err, ErrInvalidCallbackURL) {
			t.Errorf("Validate(%q) err=%v, want ErrInvalidCallbackURL", raw, err)
		}
	}
}

func TestValidator_RejectsHostnameResolvingToPrivateIP(t *testing.T) {
	v := &Validator{resolver: fakeResolver(map[string][]net.IP{
		"internal.example.com": {net.ParseIP("192.168.1.1")},
	})}
	if err := v.Validate("https://internal.example.com/cb"); !errors.Is(err, ErrInvalidCallbackURL) {
		t.Fatalf("err=%v, want ErrInvalidCallbackURL", err)
	}
}

func TestValidator_AcceptsPublicIP(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	if err := v.Validate("https://8.8.8.8/cb"); err != nil {
		t.Fatalf("Validate public ip err=%v", err)
	}
}

func TestValidator_AcceptsPublicHostname(t *testing.T) {
	v := &Validator{resolver: fakeResolver(map[string][]net.IP{
		"hook.example.com": {net.ParseIP("8.8.8.8")},
	})}
	if err := v.Validate("https://hook.example.com/cb"); err != nil {
		t.Fatalf("Validate public hostname err=%v", err)
	}
}

func TestValidator_PropagatesResolverError(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	err := v.Validate("https://nope.invalid/cb")
	if err == nil {
		t.Fatal("expected resolver failure to surface")
	}
	if !errors.Is(err, ErrInvalidCallbackURL) && !strings.Contains(err.Error(), "no such host") {
		t.Fatalf("unexpected err: %v", err)
	}
}
