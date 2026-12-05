package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rattnak/lodestone/internal/supervisor"
)

const testToken = "0123456789abcdef0123456789abcdef-test-token"

// fakeController records every call so tests can assert a refused request
// never reached it.
type fakeController struct {
	mu     sync.Mutex
	calls  []string
	nodes  map[string]supervisor.State
	failOn error
}

func newFakeController(ids ...string) *fakeController {
	c := &fakeController{nodes: map[string]supervisor.State{}}
	for _, id := range ids {
		c.nodes[id] = supervisor.StateRunning
	}
	return c
}

func (c *fakeController) record(verb, id string) { c.calls = append(c.calls, verb+" "+id) }

func (c *fakeController) Kill(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("kill", id)
	if c.failOn != nil {
		return c.failOn
	}
	st, ok := c.nodes[id]
	if !ok {
		return fmt.Errorf("%w: %q", supervisor.ErrUnknownNode, id)
	}
	if st != supervisor.StateRunning {
		return fmt.Errorf("%w: %q", supervisor.ErrNotRunning, id)
	}
	c.nodes[id] = supervisor.StateKilled
	return nil
}

func (c *fakeController) Start(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("start", id)
	if c.failOn != nil {
		return c.failOn
	}
	st, ok := c.nodes[id]
	if !ok {
		return fmt.Errorf("%w: %q", supervisor.ErrUnknownNode, id)
	}
	if st == supervisor.StateRunning {
		return fmt.Errorf("%w: %q", supervisor.ErrAlreadyRunning, id)
	}
	c.nodes[id] = supervisor.StateRunning
	return nil
}

func (c *fakeController) Status() []supervisor.Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []supervisor.Status
	for id, st := range c.nodes {
		out = append(out, supervisor.Status{ID: id, Addr: id, State: st})
	}
	return out
}

func (c *fakeController) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}

// adminGateway returns a gateway with the admin API enabled, plus the
// controller and an audit-log buffer.
func adminGateway(t *testing.T, ids ...string) (*Gateway, *fakeController, *[]string) {
	t.Helper()
	gw := New(nil, nil)
	ctl := newFakeController(ids...)
	var mu sync.Mutex
	var logs []string
	err := gw.EnableAdmin(AdminConfig{
		Token: testToken, Controller: ctl,
		Logf: func(f string, a ...any) { mu.Lock(); logs = append(logs, fmt.Sprintf(f, a...)); mu.Unlock() },
	})
	if err != nil {
		t.Fatal(err)
	}
	return gw, ctl, &logs
}

// do sends a request straight to the handler so the remote address is under
// the test's control (httptest.NewServer would always be 127.0.0.1).
func do(gw *Gateway, method, path, remote string, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.RemoteAddr = remote
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rec, req)
	return rec
}

func authed() map[string]string { return map[string]string{"Authorization": "Bearer " + testToken} }

const local = "127.0.0.1:50000"

func TestAdminIsOffByDefault(t *testing.T) {
	gw := New(nil, nil) // EnableAdmin never called
	for _, c := range []struct{ method, path string }{
		{"GET", "/api/nodes"},
		{"POST", "/api/nodes/n1/kill"},
		{"POST", "/api/nodes/n1/start"},
	} {
		// Even a request carrying a plausible token finds nothing there.
		if rec := do(gw, c.method, c.path, local, authed()); rec.Code != http.StatusNotFound {
			t.Errorf("%s %s = %d, want 404 when admin is not enabled", c.method, c.path, rec.Code)
		}
	}
}

func TestAdminRequiresToken(t *testing.T) {
	cases := map[string]map[string]string{
		"no header":      nil,
		"wrong token":    {"Authorization": "Bearer " + strings.Repeat("x", len(testToken))},
		"prefix only":    {"Authorization": "Bearer " + testToken[:10]},
		"token+suffix":   {"Authorization": "Bearer " + testToken + "x"},
		"wrong scheme":   {"Authorization": "Basic " + testToken},
		"bare token":     {"Authorization": testToken},
		"empty bearer":   {"Authorization": "Bearer "},
		"lowercase word": {"Authorization": "bearer " + testToken},
	}
	for name, hdr := range cases {
		// A fresh gateway per case: seven bad tokens in a row would otherwise
		// trip the lockout, which has its own tests below.
		gw, ctl, _ := adminGateway(t, "n1")
		rec := do(gw, "POST", "/api/nodes/n1/kill", local, hdr)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", name, rec.Code)
		}
		if rec.Header().Get("WWW-Authenticate") == "" {
			t.Errorf("%s: 401 without a WWW-Authenticate challenge", name)
		}
		if ctl.callCount() != 0 {
			t.Fatalf("%s: a rejected request reached the controller: %v", name, ctl.calls)
		}
	}
}

// lockoutGateway is adminGateway with a controllable clock.
func lockoutGateway(t *testing.T) (*Gateway, *fakeController, *time.Time) {
	t.Helper()
	gw := New(nil, nil)
	ctl := newFakeController("n1")
	clock := time.Unix(1_000_000, 0)
	if err := gw.EnableAdmin(AdminConfig{Token: testToken, Controller: ctl, now: func() time.Time { return clock }}); err != nil {
		t.Fatal(err)
	}
	return gw, ctl, &clock
}

func badToken() map[string]string { return map[string]string{"Authorization": "Bearer nope"} }

func TestAdminLocksOutAfterRepeatedBadTokens(t *testing.T) {
	gw, ctl, _ := lockoutGateway(t)
	for i := 0; i < maxTokenFailures; i++ {
		if rec := do(gw, "POST", "/api/nodes/n1/kill", local, badToken()); rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d: status %d, want 401", i+1, rec.Code)
		}
	}
	// Locked: even the correct token is refused, or guessing could continue.
	rec := do(gw, "POST", "/api/nodes/n1/kill", local, authed())
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("correct token during lockout: status %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("429 without Retry-After")
	}
	if ctl.callCount() != 0 {
		t.Fatalf("a locked-out request reached the controller: %v", ctl.calls)
	}
}

func TestAdminLockoutExpires(t *testing.T) {
	gw, ctl, clock := lockoutGateway(t)
	for i := 0; i < maxTokenFailures; i++ {
		do(gw, "POST", "/api/nodes/n1/kill", local, badToken())
	}
	*clock = clock.Add(tokenLockout - time.Second)
	if rec := do(gw, "POST", "/api/nodes/n1/kill", local, authed()); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("1s before expiry: status %d, want 429", rec.Code)
	}
	*clock = clock.Add(2 * time.Second)
	if rec := do(gw, "POST", "/api/nodes/n1/kill", local, authed()); rec.Code != http.StatusOK {
		t.Fatalf("after the lockout: status %d, want 200", rec.Code)
	}
	if ctl.callCount() != 1 {
		t.Fatalf("controller calls = %d, want 1", ctl.callCount())
	}
}

func TestAdminGoodTokenResetsFailureStreak(t *testing.T) {
	gw, _, _ := lockoutGateway(t)
	for round := 0; round < 3; round++ {
		for i := 0; i < maxTokenFailures-1; i++ {
			do(gw, "GET", "/api/nodes", local, badToken())
		}
		if rec := do(gw, "GET", "/api/nodes", local, authed()); rec.Code != http.StatusOK {
			t.Fatalf("round %d: status %d, want 200 (the streak should have reset)", round, rec.Code)
		}
	}
}

func TestAdminMissingHeaderDoesNotCountTowardLockout(t *testing.T) {
	gw, _, _ := lockoutGateway(t)
	for i := 0; i < 3*maxTokenFailures; i++ {
		if rec := do(gw, "GET", "/api/nodes", local, nil); rec.Code != http.StatusUnauthorized {
			t.Fatalf("status %d, want 401", rec.Code)
		}
	}
	if rec := do(gw, "GET", "/api/nodes", local, authed()); rec.Code != http.StatusOK {
		t.Fatalf("a page with no token must not lock the operator out; got %d", rec.Code)
	}
}

func TestAdminCrossOriginRequestsCannotTriggerLockout(t *testing.T) {
	gw, _, _ := lockoutGateway(t)
	for i := 0; i < 3*maxTokenFailures; i++ {
		hdr := map[string]string{"Authorization": "Bearer nope", "Origin": "http://evil.example"}
		if rec := do(gw, "POST", "/api/nodes/n1/kill", local, hdr); rec.Code != http.StatusForbidden {
			t.Fatalf("status %d, want 403", rec.Code)
		}
	}
	if rec := do(gw, "GET", "/api/nodes", local, authed()); rec.Code != http.StatusOK {
		t.Fatalf("cross-origin noise locked the operator out: %d", rec.Code)
	}
}

func TestAdminTokenInURLOrCookieIsNotAccepted(t *testing.T) {
	gw, ctl, _ := adminGateway(t, "n1")
	for _, hdr := range []map[string]string{nil, {"Cookie": "token=" + testToken}} {
		for _, path := range []string{
			"/api/nodes/n1/kill?token=" + testToken,
			"/api/nodes/n1/kill?access_token=" + testToken,
		} {
			if rec := do(gw, "POST", path, local, hdr); rec.Code != http.StatusUnauthorized {
				t.Errorf("POST %s hdr=%v = %d, want 401: the token is only honored in the Authorization header", path, hdr, rec.Code)
			}
		}
	}
	if ctl.callCount() != 0 {
		t.Fatalf("controller was called: %v", ctl.calls)
	}
}

func TestAdminKillAndStart(t *testing.T) {
	gw, ctl, logs := adminGateway(t, "127.0.0.1:7601")

	rec := do(gw, "POST", "/api/nodes/127.0.0.1:7601/kill", local, authed())
	if rec.Code != 200 {
		t.Fatalf("kill = %d %s", rec.Code, rec.Body)
	}
	var out struct {
		Node supervisor.Status `json:"node"`
	}
	json.NewDecoder(rec.Body).Decode(&out)
	if out.Node.ID != "127.0.0.1:7601" || out.Node.State != supervisor.StateKilled {
		t.Fatalf("kill response node = %+v, want the killed node's new state", out.Node)
	}

	rec = do(gw, "POST", "/api/nodes/127.0.0.1:7601/start", local, authed())
	if rec.Code != 200 {
		t.Fatalf("start = %d %s", rec.Code, rec.Body)
	}
	json.NewDecoder(rec.Body).Decode(&out)
	if out.Node.State != supervisor.StateRunning {
		t.Fatalf("start response node = %+v", out.Node)
	}

	if got := strings.Join(ctl.calls, ","); got != "kill 127.0.0.1:7601,start 127.0.0.1:7601" {
		t.Fatalf("controller calls = %q", got)
	}
	if len(*logs) != 2 || !strings.Contains((*logs)[0], "kill 127.0.0.1:7601") || !strings.Contains((*logs)[0], "ok") {
		t.Fatalf("audit log = %q, want one 'ok' line per action", *logs)
	}
}

func TestAdminListNodes(t *testing.T) {
	gw, _, _ := adminGateway(t, "a:1", "b:2")
	if rec := do(gw, "GET", "/api/nodes", local, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated list = %d, want 401: node pids and states are not public", rec.Code)
	}
	rec := do(gw, "GET", "/api/nodes", local, authed())
	if rec.Code != 200 {
		t.Fatalf("list = %d", rec.Code)
	}
	var out struct {
		Nodes []supervisor.Status `json:"nodes"`
	}
	json.NewDecoder(rec.Body).Decode(&out)
	if len(out.Nodes) != 2 {
		t.Fatalf("listed %d nodes, want 2", len(out.Nodes))
	}
}

func TestAdminErrorMapping(t *testing.T) {
	gw, ctl, _ := adminGateway(t, "n1")

	if rec := do(gw, "POST", "/api/nodes/ghost/kill", local, authed()); rec.Code != http.StatusNotFound {
		t.Errorf("unknown node = %d, want 404", rec.Code)
	}
	if rec := do(gw, "POST", "/api/nodes/n1/start", local, authed()); rec.Code != http.StatusConflict {
		t.Errorf("start a running node = %d, want 409", rec.Code)
	}
	do(gw, "POST", "/api/nodes/n1/kill", local, authed())
	if rec := do(gw, "POST", "/api/nodes/n1/kill", local, authed()); rec.Code != http.StatusConflict {
		t.Errorf("kill a stopped node = %d, want 409", rec.Code)
	}
	ctl.failOn = errors.New("exec: permission denied")
	rec := do(gw, "POST", "/api/nodes/n1/start", local, authed())
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "permission denied") {
		t.Errorf("launch failure = %d %s, want 500 with the reason", rec.Code, rec.Body)
	}
}

func TestAdminRejectsWrongMethod(t *testing.T) {
	gw, ctl, _ := adminGateway(t, "n1")
	// State-changing endpoints are POST only: a GET (a link, an <img>, a
	// prefetch) must never kill a node.
	// (The "/" catch-all matches these paths for any method, so the mux
	// answers 404 rather than 405; what matters is that nothing runs.)
	for _, path := range []string{"/api/nodes/n1/kill", "/api/nodes/n1/start"} {
		rec := do(gw, "GET", path, local, authed())
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("GET %s = %d, want 404 or 405", path, rec.Code)
		}
	}
	if rec := do(gw, "DELETE", "/api/nodes", local, authed()); rec.Code == 200 {
		t.Error("DELETE /api/nodes succeeded")
	}
	if ctl.callCount() != 0 {
		t.Fatalf("wrong-method requests reached the controller: %v", ctl.calls)
	}
}

func TestAdminRefusesCrossOriginEvenWithToken(t *testing.T) {
	gw, ctl, logs := adminGateway(t, "n1")
	hdr := authed()
	hdr["Origin"] = "http://evil.example"
	req := httptest.NewRequest("POST", "http://localhost:8437/api/nodes/n1/kill", nil)
	req.RemoteAddr = local
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin with a valid token = %d, want 403", rec.Code)
	}
	if ctl.callCount() != 0 {
		t.Fatal("a cross-origin request reached the controller")
	}
	if len(*logs) != 1 || !strings.Contains((*logs)[0], "cross-origin") {
		t.Fatalf("audit log = %q, want the refusal recorded", *logs)
	}
}

func TestAdminAllowsSameOriginAndNoOrigin(t *testing.T) {
	gw, _, _ := adminGateway(t, "n1", "n2")
	send := func(path, origin string) int {
		req := httptest.NewRequest("POST", "http://localhost:8437"+path, nil)
		req.RemoteAddr = local
		req.Header.Set("Authorization", "Bearer "+testToken)
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		rec := httptest.NewRecorder()
		gw.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	if code := send("/api/nodes/n1/kill", "http://localhost:8437"); code != 200 {
		t.Errorf("same-origin browser request = %d, want 200", code)
	}
	if code := send("/api/nodes/n2/kill", ""); code != 200 {
		t.Errorf("curl-style request with no Origin = %d, want 200", code)
	}
}

func TestAdminRefusesNonLoopbackClients(t *testing.T) {
	gw, ctl, _ := adminGateway(t, "n1")
	for _, remote := range []string{"203.0.113.5:4000", "192.168.1.20:4000", "[2001:db8::1]:4000", "not-an-address", ""} {
		if rec := do(gw, "POST", "/api/nodes/n1/kill", remote, authed()); rec.Code != http.StatusForbidden {
			t.Errorf("remote %q with a valid token = %d, want 403", remote, rec.Code)
		}
	}
	for _, remote := range []string{"127.0.0.1:1", "[::1]:1", "127.5.5.5:1"} {
		if rec := do(gw, "GET", "/api/nodes", remote, authed()); rec.Code != 200 {
			t.Errorf("loopback remote %q = %d, want 200", remote, rec.Code)
		}
	}
	if got := ctl.callCount(); got != 0 {
		t.Fatalf("non-loopback requests reached the controller (%d calls)", got)
	}
}

func TestEnableAdminValidatesConfig(t *testing.T) {
	gw := New(nil, nil)
	ctl := newFakeController("n1")
	if err := gw.EnableAdmin(AdminConfig{Token: "admin", Controller: ctl}); err == nil {
		t.Error("a short, guessable token was accepted")
	}
	if err := gw.EnableAdmin(AdminConfig{Token: "", Controller: ctl}); err == nil {
		t.Error("an empty token was accepted: it would authorize an empty Bearer header")
	}
	if err := gw.EnableAdmin(AdminConfig{Token: testToken}); err == nil {
		t.Error("a nil controller was accepted")
	}
	// Failed validation must not leave routes behind.
	if rec := do(gw, "GET", "/api/nodes", local, authed()); rec.Code != http.StatusNotFound {
		t.Errorf("routes registered despite invalid config: %d", rec.Code)
	}
	if err := gw.EnableAdmin(AdminConfig{Token: testToken, Controller: ctl}); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if err := gw.EnableAdmin(AdminConfig{Token: testToken, Controller: ctl}); err == nil {
		t.Error("enabling admin twice should be an error, not a panic")
	}
}

func TestAdminDoesNotDisturbPublicEndpoints(t *testing.T) {
	gw, _, _ := adminGateway(t, "n1")
	if rec := do(gw, "GET", "/api/health", "203.0.113.5:1", nil); rec.Code != 200 {
		t.Errorf("health = %d; enabling admin must not gate the public endpoints", rec.Code)
	}
	if rec := do(gw, "GET", "/", "203.0.113.5:1", nil); rec.Code != 200 {
		t.Errorf("index = %d", rec.Code)
	}
}
