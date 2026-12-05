package gateway

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/rattnak/lodestone/internal/supervisor"
)

// The admin API lets the console kill and restart cluster nodes. See
// admin_guard.go for how access to it is restricted.

// NodeController is what the admin API drives. *supervisor.Supervisor
// implements it.
type NodeController interface {
	Start(id string) error
	Kill(id string) error
	Status() []supervisor.Status
}

// AdminConfig enables the admin API.
type AdminConfig struct {
	// Token is the shared secret clients present as "Authorization: Bearer
	// <token>". Use NewAdminToken to make one.
	Token string
	// Controller performs the node operations.
	Controller NodeController
	// Logf, if set, receives one line per admin request that reached the
	// controller (the audit trail) and per rejected request.
	Logf func(format string, args ...any)

	now func() time.Time // test hook for the lockout clock
}

// EnableAdmin registers the admin routes on this gateway. It may be called at
// most once.
func (g *Gateway) EnableAdmin(cfg AdminConfig) (err error) {
	if len(cfg.Token) < minTokenLen {
		return fmt.Errorf("admin: token must be at least %d characters; use NewAdminToken", minTokenLen)
	}
	if cfg.Controller == nil {
		return errors.New("admin: a node controller is required")
	}
	logf := cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	now := cfg.now
	if now == nil {
		now = time.Now
	}
	a := &adminAPI{token: []byte(cfg.Token), ctl: cfg.Controller, logf: logf, limit: &failLimiter{now: now}}

	// ServeMux panics on a duplicate pattern; report that as an error.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("admin: already enabled (%v)", r)
		}
	}()
	g.mux.Handle("GET /api/nodes", a.guard(a.handleList))
	g.mux.Handle("POST /api/nodes/{id}/kill", a.guard(a.handleKill))
	g.mux.Handle("POST /api/nodes/{id}/start", a.guard(a.handleStart))
	return nil
}

type adminAPI struct {
	token []byte
	ctl   NodeController
	logf  func(string, ...any)
	limit *failLimiter
}

// guard applies, in order: loopback-only, same-origin, lockout, then the token. Every
// refusal is logged; none of them reaches the controller.
func (a *adminAPI) guard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")

		if !isLoopbackRemote(r.RemoteAddr) {
			a.logf("admin: refused %s %s from non-loopback %s", r.Method, r.URL.Path, r.RemoteAddr)
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "admin API is loopback-only"})
			return
		}
		if o := r.Header.Get("Origin"); o != "" && !sameOrigin(o, r.Host) {
			a.logf("admin: refused %s %s: cross-origin %q", r.Method, r.URL.Path, o)
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "cross-origin requests are not allowed"})
			return
		}
		if locked, wait := a.limit.locked(); locked {
			secs := int(wait/time.Second) + 1
			a.logf("admin: refused %s %s: locked out for %ds after repeated bad tokens", r.Method, r.URL.Path, secs)
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "too many bad tokens; try again later"})
			return
		}
		if !a.authorized(r) {
			// A request with no credentials at all is not a guess, so it
			// does not count toward a lockout.
			if r.Header.Get("Authorization") != "" && a.limit.fail() {
				a.logf("admin: locking out for %s after %d bad tokens in a row", tokenLockout, maxTokenFailures)
			}
			a.logf("admin: refused %s %s: bad or missing token", r.Method, r.URL.Path)
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing or invalid admin token"})
			return
		}
		a.limit.succeed()
		next(w, r)
	}
}

func (a *adminAPI) authorized(r *http.Request) bool {
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, prefix) {
		return false
	}
	// Constant-time so response timing does not reveal how much matched.
	return subtle.ConstantTimeCompare([]byte(h[len(prefix):]), a.token) == 1
}

func (a *adminAPI) handleList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"nodes": a.ctl.Status()})
}

func (a *adminAPI) handleKill(w http.ResponseWriter, r *http.Request) {
	a.act(w, r, "kill", a.ctl.Kill)
}

func (a *adminAPI) handleStart(w http.ResponseWriter, r *http.Request) {
	a.act(w, r, "start", a.ctl.Start)
}

func (a *adminAPI) act(w http.ResponseWriter, r *http.Request, verb string, do func(string) error) {
	id := r.PathValue("id")
	err := do(id)
	switch {
	case err == nil:
		a.logf("admin: %s %s from %s: ok", verb, id, r.RemoteAddr)
	case errors.Is(err, supervisor.ErrUnknownNode):
		a.logf("admin: %s %s from %s: unknown node", verb, id, r.RemoteAddr)
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	case errors.Is(err, supervisor.ErrAlreadyRunning), errors.Is(err, supervisor.ErrNotRunning):
		a.logf("admin: %s %s from %s: %v", verb, id, r.RemoteAddr, err)
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	default:
		a.logf("admin: %s %s from %s: failed: %v", verb, id, r.RemoteAddr, err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	for _, st := range a.ctl.Status() {
		if st.ID == id {
			writeJSON(w, http.StatusOK, map[string]any{"node": st})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
