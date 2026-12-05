package gateway

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"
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
//   - Repeated wrong tokens lock the API for a while (failLimiter).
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

// Failed-token lockout. The token is 256 random bits, so guessing it is not
// realistic, but a token chosen by a caller of EnableAdmin may be weaker, and
// an unlimited oracle is a poor default for an API that can kill nodes.
const (
	maxTokenFailures = 5
	tokenLockout     = 30 * time.Second
)

// failLimiter counts consecutive wrong tokens. After maxTokenFailures in a
// row, every request is refused until the lockout passes, correct token
// included: otherwise an attacker could keep guessing through the lockout.
//
// The cost is that a local process can lock the operator out by spamming bad
// tokens. That is accepted: the API is loopback-only, and anything on this
// machine with that ability can already reach the nodes directly. Requests
// refused earlier for being non-loopback or cross-origin never reach the
// limiter, so a web page cannot trigger a lockout.
type failLimiter struct {
	mu    sync.Mutex
	now   func() time.Time
	fails int
	until time.Time
}

// locked reports whether token checks are suspended, and for how long.
func (l *failLimiter) locked() (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if d := l.until.Sub(l.now()); d > 0 {
		return true, d
	}
	return false, 0
}

// fail records a wrong token and reports whether it started a lockout.
func (l *failLimiter) fail() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.fails++
	if l.fails >= maxTokenFailures {
		l.fails = 0
		l.until = l.now().Add(tokenLockout)
		return true
	}
	return false
}

// succeed clears the failure streak.
func (l *failLimiter) succeed() {
	l.mu.Lock()
	l.fails = 0
	l.mu.Unlock()
}
