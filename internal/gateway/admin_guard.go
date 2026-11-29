package gateway

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// Primitives behind the admin API's access checks. They are separate from the
// handlers so each can be tested on its own: the admin API can kill cluster
// nodes, so how it decides who may call it is the part that must not be wrong.
//
//   - Off by default (see EnableAdmin): unless it is enabled the routes do not
//     exist and return 404 like any other unknown path.
//   - A bearer token, generated at startup and shown only to the operator,
//     authorizes every request. It is accepted in the Authorization header
//     only — never a URL or cookie, where it would leak into logs or ride
//     along on cross-site requests.
//   - Loopback only: requests from any other address are refused, and the
//     listen address must itself be loopback (ValidateAdminAddr).
//   - Cross-origin requests are refused even with a valid token.
//
// There is deliberately no user model: it is one operator on one machine.

// minTokenLen refuses obviously guessable secrets such as "admin".
const minTokenLen = 32

// NewAdminToken returns 256 bits of randomness, hex encoded.
func NewAdminToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// ValidateAdminAddr reports whether addr, a listen address like
// "127.0.0.1:8437", binds only the loopback interface. A bare ":8437" listens
// on every interface and is rejected: the admin API must not be reachable from
// the network.
func ValidateAdminAddr(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("admin: bad listen address %q: %w", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	if host == "" {
		return fmt.Errorf("admin: %q listens on every interface; use 127.0.0.1 or localhost", addr)
	}
	return fmt.Errorf("admin: %q is not a loopback address; the admin API must not be reachable from the network", addr)
}

// isLoopbackRemote reports whether a request came from this machine.
func isLoopbackRemote(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// sameOrigin reports whether an Origin header names the same host:port the
// request was sent to.
func sameOrigin(origin, host string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	return strings.EqualFold(u.Host, host)
}
