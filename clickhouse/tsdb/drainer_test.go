// Copyright 2015-2026 Bleemeo
//
// bleemeo.com an infrastructure monitoring solution in the Cloud
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tsdb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bleemeo/squirreldb/types"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/rs/zerolog"
)

func newTestDrainer(w *walStore, write func(context.Context, []walEntry) error, maxPoints int) *walDrainer {
	return &walDrainer{
		wal:       w,
		leaseKey:  "lease",
		owner:     "test-owner",
		leaseTTL:  time.Minute,
		maxPoints: maxPoints,
		write:     write,
		metrics:   newMetrics(prometheus.NewRegistry()),
		logger:    zerolog.Nop(),
	}
}

func fillWAL(t *testing.T, w *walStore, n int) {
	t.Helper()

	entries := make([]walEntry, n)
	for i := range entries {
		entries[i] = walEntry{
			Labels: labels.FromStrings("__name__", "m"),
			TTL:    3600,
			Points: []types.MetricPoint{{Timestamp: int64(i), Value: float64(i)}},
		}
	}

	if _, err := w.Append(context.Background(), entries); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

// TestFinalDrainFlushesWAL verifies a clean-shutdown drain empties the WAL and
// hands every buffered point to the ClickHouse write func, across several insert
// cycles (maxPoints < buffered count).
func TestFinalDrainFlushesWAL(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	w := &walStore{client: newMemWALClient(), key: "wal"}
	fillWAL(t, w, 10)

	var written int

	d := newTestDrainer(w, func(_ context.Context, entries []walEntry) error {
		written += len(entries)

		return nil
	}, 3) // 3 points per insert -> 4 cycles for 10 points

	d.finalDrain(ctx)

	if written != 10 {
		t.Fatalf("write func received %d points, want 10", written)
	}

	if n, _ := w.Len(ctx); n != 0 {
		t.Fatalf("WAL length after finalDrain = %d, want 0 (fully flushed)", n)
	}
}

// TestFinalDrainKeepsEntriesOnWriteError verifies a failed ClickHouse write leaves
// the entries in the WAL (not trimmed), so nothing is silently dropped.
func TestFinalDrainKeepsEntriesOnWriteError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	w := &walStore{client: newMemWALClient(), key: "wal"}
	fillWAL(t, w, 5)

	d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
		return errors.New("clickhouse unreachable")
	}, 100)

	d.finalDrain(ctx)

	if n, _ := w.Len(ctx); n != 5 {
		t.Fatalf("WAL length after failed drain = %d, want 5 (entries preserved)", n)
	}
}

// TestFinalDrainEmptyWAL is a no-op fast path: no write func call, no error.
func TestFinalDrainEmptyWAL(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	w := &walStore{client: newMemWALClient(), key: "wal"}

	called := false

	d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
		called = true

		return nil
	}, 100)

	d.finalDrain(ctx)

	if called {
		t.Fatal("write func should not be called for an empty WAL")
	}
}

// TestDrainCycleFenceSkipsTrimOnLostLease reproduces the data-loss scenario the
// trim fence guards against: our lease lapses during the ClickHouse insert, a
// takeover node re-drains and trims the same head, then its lease also lapses (so
// the lease is now FREE). The fence must NOT re-claim that free lease and trim,
// which would drop entries appended after the takeover's trim.
func TestDrainCycleFenceSkipsTrimOnLostLease(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := newMemWALClient()
	w := &walStore{client: mem, key: "wal"}
	fillWAL(t, w, 10)

	// The write func simulates, mid-insert, a takeover node draining the same 10-entry
	// head (Trim) and 5 fresh points arriving afterwards, then the lease going free.
	var d *walDrainer

	d = newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
		if err := w.Trim(ctx, 10); err != nil {
			t.Fatalf("simulated takeover Trim: %v", err)
		}

		fillWAL(t, w, 5) //nolint:contextcheck

		mem.mu.Lock()
		delete(mem.leases, d.leaseKey) // lease lapsed and is now free
		mem.mu.Unlock()

		return nil
	}, 10)

	if _, err := d.drainCycle(ctx, false); err != nil {
		t.Fatalf("drainCycle: %v (losing the lease is not a failure)", err)
	}

	// The 5 post-takeover entries must survive: the fence sees a free (not held)
	// lease and skips the trim. With the old LeaseAcquire fence the free lease would
	// be re-granted and Trim(10) would delete them.
	if n, _ := w.Len(ctx); n != 5 {
		t.Fatalf("WAL length after fenced drainCycle = %d, want 5 (post-takeover entries preserved)", n)
	}
}

func TestDrainRetryBackoff(t *testing.T) {
	t.Parallel()

	cases := []struct {
		failures int
		want     time.Duration
	}{
		{0, 0},
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{5, 16 * time.Second},
		{6, drainMaxRetryBackoff},
		{1000, drainMaxRetryBackoff}, // must not overflow
	}

	for _, tc := range cases {
		if got := drainRetryBackoff(tc.failures); got != tc.want {
			t.Errorf("drainRetryBackoff(%d) = %s, want %s", tc.failures, got, tc.want)
		}
	}
}

// attemptRecorder records when the drainer's write func is called, relative to
// start (synctest fake time).
type attemptRecorder struct {
	mu    sync.Mutex
	start time.Time
	at    []time.Duration
}

func (r *attemptRecorder) record() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.at = append(r.at, time.Since(r.start))
}

func (r *attemptRecorder) get() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]time.Duration(nil), r.at...)
}

// startDrainer runs d.run in the background and returns a function that stops it
// and waits for it to return.
func startDrainer(d *walDrainer) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		d.run(ctx)
	}()

	return func() {
		cancel()
		<-done
	}
}

// TestDrainerBacksOffOnWriteError verifies that a failing ClickHouse write is
// retried with an exponential backoff instead of on every poll: each attempt
// re-reads and decodes the WAL, which burns CPU while ClickHouse is down.
func TestDrainerBacksOffOnWriteError(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		w := &walStore{client: newMemWALClient(), key: "wal"}
		fillWAL(t, w, 10)

		rec := &attemptRecorder{start: time.Now()}

		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
			rec.record()

			return errors.New("clickhouse unreachable")
		}, 100)

		stop := startDrainer(d)

		time.Sleep(time.Minute)
		stop()

		attempts := rec.get()

		// The first attempt is on the first poll, then the delay doubles on each
		// failure (1s, 2s, 4s, 8s, 16s); the next one (capped at 30s) is past 1 minute.
		want := []int{1, 2, 4, 8, 16, 32}
		if len(attempts) != len(want) {
			t.Fatalf("write attempts at %v, want at %v seconds", attempts, want)
		}

		for i, at := range attempts {
			if at != time.Duration(want[i])*time.Second {
				t.Fatalf("write attempts at %v, want at %v seconds", attempts, want)
			}
		}

		if n, _ := w.Len(context.Background()); n != 10 {
			t.Fatalf("WAL length = %d, want 10 (nothing trimmed on failure)", n)
		}
	})
}

// TestDrainerPausesWhileUnreachable verifies the drainer doesn't touch the WAL
// while no ClickHouse host is reachable, and drains right away (not after the
// pending backoff) once a host is reachable again.
func TestDrainerPausesWhileUnreachable(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		w := &walStore{client: newMemWALClient(), key: "wal"}
		fillWAL(t, w, 10)

		rec := &attemptRecorder{start: time.Now()}

		var reachable, healthy atomic.Bool

		reachable.Store(true)

		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
			rec.record()

			if !healthy.Load() {
				return errors.New("clickhouse unreachable")
			}

			return nil
		}, 100)
		d.reachable = reachable.Load

		stop := startDrainer(d)
		defer stop()

		// Failing writes at 1s, 2s, 4s, 8s and 16s; the next retry is due at 32s.
		time.Sleep(20*time.Second + time.Second/2)

		if attempts := rec.get(); len(attempts) != 5 {
			t.Fatalf("write attempts at %v before ClickHouse went unreachable, want 5", attempts)
		}

		// The health monitor now reports ClickHouse unreachable: no drain at all.
		reachable.Store(false)
		time.Sleep(5 * time.Second)

		if attempts := rec.get(); len(attempts) != 5 {
			t.Fatalf("write attempts at %v while ClickHouse is unreachable, want none after 20s", attempts)
		}

		if st := d.state(); !strings.Contains(st.lastErr, "paused") {
			t.Fatalf("last drainer error = %q while unreachable, want the pause recorded", st.lastErr)
		}

		// ClickHouse is back (at 25.5s): drained on the next poll (26s), not at 32s.
		reachable.Store(true)
		healthy.Store(true)
		time.Sleep(time.Second)

		if attempts := rec.get(); len(attempts) != 6 || attempts[5] != 26*time.Second {
			t.Fatalf("write attempts at %v, want a 6th one at 26s once ClickHouse is reachable", attempts)
		}

		if n, _ := w.Len(ctx); n != 0 {
			t.Fatalf("WAL length = %d, want 0 (drained once ClickHouse is back)", n)
		}

		if st := d.state(); st.lastErr != "" {
			t.Fatalf("last drainer error = %q after the drain resumed, want the pause cleared", st.lastErr)
		}
	})
}

// TestDrainCycleStopsAfterPartialBatch verifies a periodic cycle does not loop
// on the points appended during its insert: with continuous ingestion that would
// make one tiny insert per loop instead of one insert per flush delay.
func TestDrainCycleStopsAfterPartialBatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	w := &walStore{client: newMemWALClient(), key: "wal"}
	fillWAL(t, w, 10)

	var calls int

	d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
		calls++

		fillWAL(t, w, 2) //nolint:contextcheck // ingestion continues during the insert

		return nil
	}, 100)

	if trimmed, err := d.drainCycle(ctx, false); err != nil || trimmed != 10 {
		t.Fatalf("drainCycle = %d, %v, want 10, nil", trimmed, err)
	}

	if calls != 1 {
		t.Fatalf("write func called %d times, want 1", calls)
	}

	if n, _ := w.Len(ctx); n != 2 {
		t.Fatalf("WAL length = %d, want 2 (points appended during the insert, left for the next cycle)", n)
	}

	if d.lastDrained.Load() == 0 {
		t.Fatal("lastDrained not set after catching up")
	}
}

// TestDrainCycleContinuesOnFullBatch verifies a periodic cycle keeps inserting
// while batches are full, so a backlog drains without waiting a flush delay per
// batch.
func TestDrainCycleContinuesOnFullBatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	w := &walStore{client: newMemWALClient(), key: "wal"}
	fillWAL(t, w, 10)

	var sizes []int

	d := newTestDrainer(w, func(_ context.Context, entries []walEntry) error {
		sizes = append(sizes, len(entries))

		return nil
	}, 3)

	if trimmed, err := d.drainCycle(ctx, false); err != nil || trimmed != 10 {
		t.Fatalf("drainCycle = %d, %v, want 10, nil", trimmed, err)
	}

	if len(sizes) != 4 || sizes[3] != 1 {
		t.Fatalf("insert sizes = %v, want [3 3 3 1]", sizes)
	}

	if n, _ := w.Len(ctx); n != 0 {
		t.Fatalf("WAL length = %d, want 0", n)
	}
}

// TestFinalDrainReleasesLease verifies the lease is free after finalDrain, so a
// takeover node acquires it immediately instead of waiting out the TTL. Checked for
// both the drained path and the empty-WAL fast path.
func TestFinalDrainReleasesLease(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	assertLeaseFree := func(t *testing.T, client walClient, key string) {
		t.Helper()

		held, err := client.LeaseAcquire(ctx, key, "takeover-node", time.Minute)
		if err != nil {
			t.Fatalf("LeaseAcquire: %v", err)
		}

		if !held {
			t.Fatal("lease still held after finalDrain; a takeover must wait for the TTL")
		}
	}

	t.Run("after draining", func(t *testing.T) {
		t.Parallel()

		mem := newMemWALClient()
		w := &walStore{client: mem, key: "wal"}
		fillWAL(t, w, 4) //nolint:contextcheck

		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error { return nil }, 2)
		d.finalDrain(ctx)

		assertLeaseFree(t, mem, d.leaseKey)
	})

	t.Run("empty WAL fast path", func(t *testing.T) {
		t.Parallel()

		mem := newMemWALClient()
		w := &walStore{client: mem, key: "wal"}

		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error { return nil }, 2)
		// Simulate having been the leader (as the periodic loop would leave it).
		if _, err := mem.LeaseAcquire(ctx, d.leaseKey, d.owner, time.Minute); err != nil {
			t.Fatalf("pre-acquire: %v", err)
		}

		d.finalDrain(ctx)

		assertLeaseFree(t, mem, d.leaseKey)
	})
}

// TestDrainerRestartsBackoffAfterProgress verifies that a cycle which wrote and
// trimmed part of the WAL before failing restarts the backoff instead of
// escalating it: ClickHouse is accepting writes, so a large backlog with
// occasional insert errors must keep draining every poll, not every 30s.
func TestDrainerRestartsBackoffAfterProgress(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		w := &walStore{client: newMemWALClient(), key: "wal"}
		fillWAL(t, w, 10)

		var calls atomic.Int32

		// 2 points per insert; every other insert fails, so each cycle trims one
		// batch then stops on an error.
		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
			if calls.Add(1)%2 == 0 {
				return errors.New("insert timeout")
			}

			return nil
		}, 2)

		stop := startDrainer(d)

		// One batch per poll: 5 cycles (1s..5s) drain the 10 points. With an
		// escalating backoff the cycles would run at 1, 2, 4, 8s and leave 4 points.
		time.Sleep(5*time.Second + time.Second/2)
		stop()

		if n, _ := w.Len(context.Background()); n != 0 {
			t.Fatalf("WAL length = %d after 5 partially failing cycles, want 0", n)
		}
	})
}

// TestDrainerRetriesWhenHostBecomesReady verifies that the backoff is dropped when
// a reachable but unready host (e.g. missing table) becomes ready again, so the
// WAL drains right away instead of after up to drainMaxRetryBackoff.
func TestDrainerRetriesWhenHostBecomesReady(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		w := &walStore{client: newMemWALClient(), key: "wal"}
		fillWAL(t, w, 10)

		rec := &attemptRecorder{start: time.Now()}

		var ready, healthy atomic.Bool

		ready.Store(true)

		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
			rec.record()

			if !healthy.Load() {
				return errors.New("table datapoint_input does not exist")
			}

			return nil
		}, 100)
		d.reachable = func() bool { return true }
		d.ready = ready.Load

		stop := startDrainer(d)
		defer stop()

		// Failing writes at 1s, 2s, 4s, 8s and 16s; the next retry is due at 32s.
		time.Sleep(20*time.Second + time.Second/2)

		// The host is reported unready (table missing) then ready again at 25.5s.
		ready.Store(false)
		time.Sleep(5 * time.Second)

		if attempts := rec.get(); len(attempts) != 5 {
			t.Fatalf("write attempts at %v, want 5 (still backing off)", attempts)
		}

		ready.Store(true)
		healthy.Store(true)
		time.Sleep(time.Second)

		if attempts := rec.get(); len(attempts) != 6 || attempts[5] != 26*time.Second {
			t.Fatalf("write attempts at %v, want a 6th one at 26s once the host is ready", attempts)
		}

		if n, _ := w.Len(context.Background()); n != 0 {
			t.Fatalf("WAL length = %d, want 0 (drained once the host is ready)", n)
		}
	})
}

// TestDrainerKeepsBackoffWhenItsFailureCausesOutage verifies that the "recovery"
// following an outage caused by the drain's own failure doesn't clear the
// backoff. Routing demotes a host on a connection-level insert error (e.g. a read
// timeout on an overloaded ClickHouse) and re-probes it; the ping succeeds, so
// the host is reachable and ready again a moment later. Clearing the backoff on
// that would retry the full batch every couple of seconds forever.
func TestDrainerKeepsBackoffWhenItsFailureCausesOutage(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		w := &walStore{client: newMemWALClient(), key: "wal"}
		fillWAL(t, w, 10)

		rec := &attemptRecorder{start: time.Now()}

		var reachable, ready atomic.Bool

		reachable.Store(true)
		ready.Store(true)

		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
			rec.record()

			// Routing demotes the host, and its re-probe restores it 1.5s later.
			reachable.Store(false)
			ready.Store(false)
			time.AfterFunc(1500*time.Millisecond, func() {
				reachable.Store(true)
				ready.Store(true)
			})

			return errors.New("read: i/o timeout")
		}, 100)
		d.reachable = reachable.Load
		d.ready = ready.Load

		stop := startDrainer(d)

		time.Sleep(40 * time.Second)
		stop()

		// The backoff still grows: 1s, 2s, 4s, 8s, 16s after each failure (a retry
		// due while the host is demoted runs once it is back). Clearing the backoff
		// on each recovery would retry every 2s.
		want := []time.Duration{
			1 * time.Second, 3 * time.Second, 5 * time.Second,
			9 * time.Second, 17 * time.Second, 33 * time.Second,
		}

		if attempts := rec.get(); !slices.Equal(attempts, want) {
			t.Fatalf("write attempts at %v, want them at %v", attempts, want)
		}
	})
}

// TestDrainerRetriesWhenUnreadyHostBecomesReady verifies that failures while no
// host is ready (e.g. a missing table, before and during the failures) are
// retried right away once a host is ready again.
func TestDrainerRetriesWhenUnreadyHostBecomesReady(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		w := &walStore{client: newMemWALClient(), key: "wal"}
		fillWAL(t, w, 10)

		rec := &attemptRecorder{start: time.Now()}

		var ready, healthy atomic.Bool

		d := newTestDrainer(w, func(_ context.Context, _ []walEntry) error {
			rec.record()

			if !healthy.Load() {
				return errors.New("table datapoint_input does not exist")
			}

			return nil
		}, 100)
		d.reachable = func() bool { return true }
		d.ready = ready.Load

		stop := startDrainer(d)
		defer stop()

		// Failing writes at 1s, 2s, 4s, 8s and 16s, all while the host is unready;
		// the next retry is due at 32s.
		time.Sleep(20*time.Second + time.Second/2)

		ready.Store(true)
		healthy.Store(true)
		time.Sleep(time.Second)

		if attempts := rec.get(); len(attempts) != 6 || attempts[5] != 21*time.Second {
			t.Fatalf("write attempts at %v, want a 6th one at 21s once the host is ready", attempts)
		}

		if n, _ := w.Len(context.Background()); n != 0 {
			t.Fatalf("WAL length = %d, want 0 (drained once the host is ready)", n)
		}
	})
}
