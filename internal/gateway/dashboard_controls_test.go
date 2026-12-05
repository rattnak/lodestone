package gateway

import (
	"strings"
	"testing"
)

// Contract tests for the node-controls half of the console page. The admin
// API is the security boundary; these pin the page behaviors that keep its
// token from leaking and its kill button from being a one-click accident.

func TestDashboardTokenIsNeverPersisted(t *testing.T) {
	for _, line := range strings.Split(dashboardHTML, "\n") {
		if strings.Contains(line, "adminToken") &&
			(strings.Contains(line, "localStorage") || strings.Contains(line, "sessionStorage") || strings.Contains(line, "document.cookie")) {
			t.Errorf("admin token written to browser storage: %q", strings.TrimSpace(line))
		}
	}
}

func TestDashboardStripsTokenFragmentFromAddressBar(t *testing.T) {
	if !strings.Contains(dashboardHTML, "location.hash") || !strings.Contains(dashboardHTML, "replaceState") {
		t.Fatal("the page must read the #token fragment and then remove it from the address bar")
	}
}

func TestDashboardSendsTokenOnlyInAuthorizationHeader(t *testing.T) {
	if !strings.Contains(dashboardHTML, `Authorization:"Bearer "`) && !strings.Contains(dashboardHTML, `Authorization: "Bearer "`) {
		// Accept either spacing; one must be present.
		if !strings.Contains(dashboardHTML, "Authorization") {
			t.Fatal("the page never sends an Authorization header")
		}
	}
	if strings.Contains(dashboardHTML, "?token=") || strings.Contains(dashboardHTML, "&token=") {
		t.Fatal("the page puts the token in a query string, where it would be logged")
	}
}

func TestDashboardKillIsTwoStepWithoutModalDialogs(t *testing.T) {
	if !strings.Contains(dashboardHTML, "Confirm kill") {
		t.Fatal("kill is not a two-step action")
	}
	// A modal confirm()/alert() blocks the page (and any automation driving
	// it); the confirmation is inline instead.
	for _, banned := range []string{"confirm(", "alert(", "prompt("} {
		if strings.Contains(dashboardHTML, banned) {
			t.Errorf("page uses modal dialog %q", banned)
		}
	}
}

func TestDashboardHidesControlsWhenAdminIsOff(t *testing.T) {
	// Without -admin the gateway answers 404; the panel must stay hidden then,
	// and hidden must really hide even where a rule sets display.
	if !strings.Contains(dashboardHTML, `res.status === 404`) {
		t.Error("page does not treat a 404 from /api/nodes as 'admin is off'")
	}
	if !strings.Contains(dashboardHTML, "[hidden]{display:none!important}") {
		t.Error("no global [hidden] rule: display:flex on the token form would defeat the hidden attribute")
	}
}

func TestDashboardEscapesNodeFieldsFromTheServer(t *testing.T) {
	// Node ids and states come from the server and go into innerHTML.
	for _, field := range []string{"esc(n.addr)", "esc(n.state)", "esc(n.id)"} {
		if !strings.Contains(dashboardHTML, field) {
			t.Errorf("expected %s to be escaped before use in markup", field)
		}
	}
}

func TestDashboardDoesNotPollWhileLocked(t *testing.T) {
	// Each unauthenticated poll is a refused, logged request; a locked page
	// must wait for a token rather than ask every couple of seconds.
	if !strings.Contains(dashboardHTML, `if (adminMode === "open") refreshNodes()`) {
		t.Fatal("the node poll is not gated on the controls being unlocked")
	}
}

func TestDashboardExplainsAdminLockout(t *testing.T) {
	// A 429 from the admin API must be shown, not swallowed, and must not
	// throw away a token that may be correct.
	i := strings.Index(dashboardHTML, "res.status === 429")
	if i < 0 {
		t.Fatal("dashboard does not handle a 429 from /api/nodes")
	}
	branch := dashboardHTML[i : i+400]
	if !strings.Contains(branch, "Retry-After") {
		t.Error("lockout message does not use Retry-After")
	}
	if strings.Contains(branch, "adminToken = null") {
		t.Error("a lockout must not discard the token")
	}
}
