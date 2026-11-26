package gateway

import (
	"math"
	"sync"
	"testing"
	"time"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestHistoryFirstObservationOnlySetsBaseline(t *testing.T) {
	h := NewHistory(8)
	h.Observe(1_000, 100, 200, 300)
	if h.Len() != 0 {
		t.Fatalf("Len = %d after one observation, want 0", h.Len())
	}
}

func TestHistoryDerivesRatesFromCounterDeltas(t *testing.T) {
	h := NewHistory(8)
	h.Observe(1_000, 100, 0, 0)
	h.Observe(3_000, 300, 40, 10) // 2s later: +200 puts, +40 gets, +10 searches
	got := h.Window(0)
	if len(got) != 1 {
		t.Fatalf("got %d samples, want 1", len(got))
	}
	s := got[0]
	if s.UnixMs != 3_000 || !near(s.Put, 100) || !near(s.Get, 20) || !near(s.Search, 5) {
		t.Fatalf("sample = %+v, want t=3000 put=100 get=20 search=5", s)
	}
}

func TestHistoryRingKeepsNewestInOrder(t *testing.T) {
	h := NewHistory(4)
	for i := int64(0); i <= 10; i++ {
		h.Observe(i*1000, uint64(i)*10, 0, 0)
	}
	got := h.Window(0)
	if len(got) != 4 {
		t.Fatalf("retained %d samples, want capacity 4", len(got))
	}
	for i, s := range got {
		want := int64(7+i) * 1000 // samples 7..10 survive; 1..6 were overwritten
		if s.UnixMs != want {
			t.Fatalf("sample %d at t=%d, want %d (order broken after wrap)", i, s.UnixMs, want)
		}
	}
}

func TestHistoryCounterResetRebaselines(t *testing.T) {
	h := NewHistory(8)
	h.Observe(1_000, 5_000, 5_000, 5_000)
	h.Observe(2_000, 5_100, 5_000, 5_000)
	// Server restarted: counters fall back to near zero. That must not appear
	// as a sample (the uint64 subtraction would wrap to ~1.8e19 ops/s).
	h.Observe(3_000, 10, 0, 0)
	h.Observe(4_000, 70, 0, 0)
	got := h.Window(0)
	if len(got) != 2 {
		t.Fatalf("got %d samples, want 2 (restart interval skipped)", len(got))
	}
	if !near(got[0].Put, 100) || !near(got[1].Put, 60) {
		t.Fatalf("puts/s = %v, %v; want 100, 60", got[0].Put, got[1].Put)
	}
}

func TestHistoryIgnoresNonAdvancingTimestamps(t *testing.T) {
	h := NewHistory(8)
	h.Observe(2_000, 100, 0, 0)
	h.Observe(2_000, 200, 0, 0) // duplicate timestamp: dt would be zero
	h.Observe(1_000, 300, 0, 0) // out of order
	if h.Len() != 0 {
		t.Fatalf("Len = %d, want 0 — no sample for dt <= 0", h.Len())
	}
}

func TestHistoryBreakDropsBaseline(t *testing.T) {
	h := NewHistory(8)
	h.Observe(1_000, 0, 0, 0)
	h.Observe(2_000, 10, 0, 0)
	h.Break()
	// Without Break this would record 9000 puts averaged over 100s.
	h.Observe(102_000, 9_010, 0, 0)
	if h.Len() != 1 {
		t.Fatalf("Len = %d, want 1 — the first post-Break snapshot is only a baseline", h.Len())
	}
}

func TestHistoryWindowIsRelativeToNewestSample(t *testing.T) {
	h := NewHistory(16)
	// Timestamps far in the past relative to any wall clock: the window must
	// still select by distance from the newest sample, not from time.Now().
	base := int64(1_000_000)
	for i := int64(0); i <= 10; i++ {
		h.Observe(base+i*1000, uint64(i), 0, 0)
	}
	got := h.Window(3 * time.Second)
	if len(got) != 4 { // newest at +10s; cutoff +7s keeps +7,+8,+9,+10
		t.Fatalf("got %d samples in 3s window, want 4", len(got))
	}
	if got[0].UnixMs != base+7000 || got[3].UnixMs != base+10000 {
		t.Fatalf("window spans %d..%d, want %d..%d", got[0].UnixMs, got[3].UnixMs, base+7000, base+10000)
	}
}

func TestHistoryEmptyWindow(t *testing.T) {
	h := NewHistory(4)
	if got := h.Window(time.Minute); len(got) != 0 {
		t.Fatalf("empty history returned %d samples", len(got))
	}
}

func TestHistoryConcurrentUse(t *testing.T) {
	h := NewHistory(64)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := int64(0); i < 2000; i++ {
			h.Observe(i*1000, uint64(i), uint64(i), uint64(i))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			_ = h.Window(10 * time.Second)
			_ = h.Len()
		}
	}()
	wg.Wait()
	if h.Len() != 64 {
		t.Fatalf("Len = %d, want a full ring of 64", h.Len())
	}
}
