package gateway

import (
	"strings"
	"testing"
)

// The console is a single static page, so these tests pin the contract
// between it and the gateway rather than its pixels.

func TestDashboardUsesHistoryEndpoint(t *testing.T) {
	if !strings.Contains(dashboardHTML, "/api/history") {
		t.Fatal("dashboard does not load /api/history, so charts would be lost on reload")
	}
}

func TestDashboardRangesFitWithinServerHistory(t *testing.T) {
	// The page asks for its longest range up front; the server must retain at
	// least that much or the chart would silently show less than it claims.
	if !strings.Contains(dashboardHTML, `"15m":900`) {
		t.Fatal("dashboard no longer declares a 15m (900s) range")
	}
	if got := int(maxHistoryWindow.Seconds()); got < 900 {
		t.Fatalf("gateway retains %ds of history, less than the 900s the 15m chart requests", got)
	}
	for _, r := range []string{"1m", "5m", "15m"} {
		if !strings.Contains(dashboardHTML, `data-r="`+r+`"`) {
			t.Errorf("no range button for %s", r)
		}
	}
}

func TestDashboardHasNoStaleBrowserSideSeries(t *testing.T) {
	// Rates now come from the shared history; a leftover local series would
	// mean two sources of truth.
	for _, gone := range []string{"series.put", "series.get", "series.srch", "function push("} {
		if strings.Contains(dashboardHTML, gone) {
			t.Errorf("dashboard still references %q", gone)
		}
	}
}

func TestDashboardGuardsLocalStorage(t *testing.T) {
	// localStorage throws in private windows and with site data blocked; the
	// remembered range is a convenience and must never break the page. Every
	// line that touches it has to sit inside a try.
	for _, line := range strings.Split(dashboardHTML, "\n") {
		if strings.Contains(line, "localStorage") && !strings.Contains(line, "try") {
			t.Errorf("unguarded localStorage use: %q", strings.TrimSpace(line))
		}
	}
}

func TestDashboardExplainsRejectedAuthToken(t *testing.T) {
	if !strings.Contains(dashboardHTML, "d.authRejected") {
		t.Fatal("the page does not handle authRejected, so a bad token would look like a standalone node")
	}
}
