package gateway

import "testing"

func TestAdminOriginPortAndHostMustMatch(t *testing.T) {
	for origin, want := range map[string]bool{
		"http://localhost:8437":      true,
		"http://LOCALHOST:8437":      true,
		"http://localhost:9999":      false, // another local app on another port
		"http://localhost":           false, // missing port
		"http://127.0.0.1:8437":      false, // different host string than the request's
		"http://localhost:8437.evil": false,
		"null":                       false, // sandboxed iframes and file:// pages
		"":                           false,
		"://bad":                     false,
	} {
		if got := sameOrigin(origin, "localhost:8437"); got != want {
			t.Errorf("sameOrigin(%q) = %v, want %v", origin, got, want)
		}
	}
}

func TestNewAdminToken(t *testing.T) {
	a, err := NewAdminToken()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewAdminToken()
	if len(a) != 64 || a == b {
		t.Fatalf("tokens %q, %q: want 64 hex chars, distinct each call", a, b)
	}
	if len(a) < minTokenLen {
		t.Fatal("generated tokens must satisfy the minimum length EnableAdmin enforces")
	}
}

func TestValidateAdminAddr(t *testing.T) {
	for addr, ok := range map[string]bool{
		"127.0.0.1:8437":   true,
		"localhost:8437":   true,
		"[::1]:8437":       true,
		"127.9.9.9:80":     true,
		":8437":            false, // every interface
		"0.0.0.0:8437":     false,
		"[::]:8437":        false,
		"192.168.1.5:80":   false,
		"example.com:80":   false,
		"8437":             false, // no host:port
		"":                 false,
		"localhost.evil:1": false,
	} {
		if err := ValidateAdminAddr(addr); (err == nil) != ok {
			t.Errorf("ValidateAdminAddr(%q) err=%v, want ok=%v", addr, err, ok)
		}
	}
}
