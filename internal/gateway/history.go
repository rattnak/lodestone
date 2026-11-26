package gateway

import (
	"sync"
	"time"
)

// DefaultHistoryCapacity holds 30 minutes of samples at the 1s telemetry
// interval — enough to back a 15-minute chart with headroom.
const DefaultHistoryCapacity = 1800

// Sample is one throughput reading: operations per second, derived from the
// delta between two consecutive telemetry counter snapshots.
type Sample struct {
	UnixMs int64   `json:"t"`
	Put    float64 `json:"put"`
	Get    float64 `json:"get"`
	Search float64 `json:"search"`
}

// History is a fixed-capacity ring of throughput samples. The dashboard used
// to derive rates in the browser from a 60-point window, so a page reload lost
// them; keeping the ring in the gateway lets any client load recent history.
//
// It is safe for concurrent use.
type History struct {
	mu   sync.Mutex
	buf  []Sample
	next int // index the next sample is written to
	n    int // number of valid samples, at most len(buf)

	// Counter baseline for the next delta.
	havePrev                  bool
	prevMs                    int64
	prevPuts, prevGets, prevS uint64
}

// NewHistory returns a ring that retains the most recent capacity samples.
func NewHistory(capacity int) *History {
	if capacity <= 0 {
		capacity = DefaultHistoryCapacity
	}
	return &History{buf: make([]Sample, capacity)}
}

// Observe records a telemetry snapshot's cumulative counters. The first
// observation only sets the baseline. After that, each call appends the
// per-second rate since the previous one.
//
// A counter that moves backwards means the server restarted, and a
// non-advancing timestamp means a duplicate or out-of-order frame. In both
// cases the snapshot becomes the new baseline and no sample is recorded, so a
// restart never shows up as a huge negative or wrapped-around spike.
func (h *History) Observe(unixMs int64, puts, gets, searches uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	prevOK := h.havePrev && unixMs > h.prevMs &&
		puts >= h.prevPuts && gets >= h.prevGets && searches >= h.prevS
	if prevOK {
		dt := float64(unixMs-h.prevMs) / 1000
		h.push(Sample{
			UnixMs: unixMs,
			Put:    float64(puts-h.prevPuts) / dt,
			Get:    float64(gets-h.prevGets) / dt,
			Search: float64(searches-h.prevS) / dt,
		})
	}
	h.havePrev = true
	h.prevMs, h.prevPuts, h.prevGets, h.prevS = unixMs, puts, gets, searches
}

// Break forgets the counter baseline. Call it when the telemetry stream drops,
// so the first snapshot after reconnecting does not average a rate across the
// outage.
func (h *History) Break() {
	h.mu.Lock()
	h.havePrev = false
	h.mu.Unlock()
}

func (h *History) push(s Sample) {
	h.buf[h.next] = s
	h.next = (h.next + 1) % len(h.buf)
	if h.n < len(h.buf) {
		h.n++
	}
}

// Len reports how many samples are retained.
func (h *History) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.n
}

// Window returns the retained samples in chronological order, limited to the
// last d before the newest sample. The window is measured against the newest
// sample rather than the gateway's wall clock, so a skewed clock on the server
// cannot empty the result. A non-positive d returns everything retained.
func (h *History) Window(d time.Duration) []Sample {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]Sample, 0, h.n)
	start := (h.next - h.n + len(h.buf)) % len(h.buf)
	for i := 0; i < h.n; i++ {
		out = append(out, h.buf[(start+i)%len(h.buf)])
	}
	if d <= 0 || len(out) == 0 {
		return out
	}
	cutoff := out[len(out)-1].UnixMs - d.Milliseconds()
	i := 0
	for i < len(out) && out[i].UnixMs < cutoff {
		i++
	}
	return out[i:]
}
