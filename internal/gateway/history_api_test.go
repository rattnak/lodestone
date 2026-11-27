package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type historyResp struct {
	IntervalMs int      `json:"intervalMs"`
	Samples    []Sample `json:"samples"`
}

func getHistory(t *testing.T, url string) (int, historyResp) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out historyResp
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestHistoryEndpointShapeAndWindow(t *testing.T) {
	gw := New(nil, nil)
	for i := int64(0); i <= 120; i++ { // two minutes of 1s samples
		gw.hist.Observe(i*1000, uint64(i)*10, 0, 0)
	}
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	code, def := getHistory(t, srv.URL+"/api/history")
	if code != 200 || def.IntervalMs != telemetryIntervalMs {
		t.Fatalf("status %d interval %d", code, def.IntervalMs)
	}
	if len(def.Samples) != 120 { // default 5m window covers all 120
		t.Fatalf("default window returned %d samples, want 120", len(def.Samples))
	}
	if def.Samples[0].Put != 10 {
		t.Fatalf("put rate = %v, want 10/s", def.Samples[0].Put)
	}

	_, last30 := getHistory(t, srv.URL+"/api/history?window=30")
	if len(last30.Samples) != 31 { // newest, plus the 30s before it, inclusive
		t.Fatalf("window=30 returned %d samples, want 31", len(last30.Samples))
	}
	if last30.Samples[len(last30.Samples)-1].UnixMs != 120_000 {
		t.Fatal("window should end at the newest sample")
	}
}

func TestHistoryEndpointRejectsBadWindow(t *testing.T) {
	gw := New(nil, nil)
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	for _, q := range []string{"window=abc", "window=0", "window=-5", "window=1.5"} {
		if code, _ := getHistory(t, srv.URL+"/api/history?"+q); code != http.StatusBadRequest {
			t.Errorf("?%s status %d, want 400", q, code)
		}
	}
}

func TestHistoryEndpointClampsHugeWindow(t *testing.T) {
	gw := New(nil, nil)
	gw.hist.Observe(0, 0, 0, 0)
	gw.hist.Observe(1000, 5, 0, 0)
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	code, out := getHistory(t, srv.URL+"/api/history?window=999999999")
	if code != 200 || len(out.Samples) != 1 {
		t.Fatalf("status %d, %d samples; an oversized window should be clamped, not rejected", code, len(out.Samples))
	}
}

func TestHistoryEndpointEmptyIsEmptyArrayNotNull(t *testing.T) {
	gw := New(nil, nil)
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/history")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var raw map[string]json.RawMessage
	json.NewDecoder(resp.Body).Decode(&raw)
	if string(raw["samples"]) != "[]" {
		t.Fatalf("samples = %s, want [] so the dashboard can iterate it", raw["samples"])
	}
}

func TestHistoryEndpointMethod(t *testing.T) {
	gw := New(nil, nil)
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/api/history", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST status %d, want 405", resp.StatusCode)
	}
}

// TestCollectRecordsLiveRates runs the collector against a real server, drives
// writes, and waits for a non-zero put rate to show up in the history.
func TestCollectRecordsLiveRates(t *testing.T) {
	cl := liveServer(t)
	gw := New(cl, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { gw.Collect(ctx); close(done) }()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		cl.Put(context.Background(), []byte("k"), []byte("v"))
		for _, s := range gw.hist.Window(0) {
			if s.Put > 0 {
				cancel()
				<-done
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatalf("no non-zero put rate recorded; samples = %+v", gw.hist.Window(0))
}

func TestCollectStopsOnCancel(t *testing.T) {
	gw := New(liveServer(t), nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { gw.Collect(ctx); close(done) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Collect did not return after its context was cancelled")
	}
}
