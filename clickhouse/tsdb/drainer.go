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
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
)

const (
	// drainPollInterval is how often a node re-checks the drainer lease and the WAL
	// length. It also bounds the lease-refresh cadence, so it must be well below the
	// lease TTL.
	drainPollInterval = time.Second

	// drainMaxRetryBackoff caps the delay between drain attempts after consecutive
	// failures (see drainRetryBackoff). Every attempt reads and decodes up to
	// maxPoints entries from the WAL before the ClickHouse write can fail, so
	// retrying a large backlog every poll while ClickHouse is failing burns a lot
	// of CPU (on both SquirrelDB and Redis) for nothing.
	drainMaxRetryBackoff = 30 * time.Second
)

// errClickHouseUnreachable is recorded for the status page while the drain is
// paused because no ClickHouse host is reachable.
var errClickHouseUnreachable = errors.New("no reachable ClickHouse host, WAL drain paused")

// drainPausedErrMsg is the noteError message of the pause (see clearPauseError).
const drainPausedErrMsg = "drain WAL"

// drainRetryBackoff returns how long to wait before the next drain attempt after
// the given number of consecutive failed attempts: drainPollInterval doubled on
// each failure, capped at drainMaxRetryBackoff.
func drainRetryBackoff(failures int) time.Duration {
	if failures <= 0 {
		return 0
	}

	backoff := drainPollInterval

	for range failures - 1 {
		backoff *= 2

		if backoff >= drainMaxRetryBackoff {
			return drainMaxRetryBackoff
		}
	}

	return backoff
}

// walDrainer is the single cluster-wide loop that writes the Redis WAL to
// ClickHouse. Every node runs one, but only the lease holder ("leader") drains;
// the others idle-poll and take over within ~the lease TTL if the leader dies.
type walDrainer struct {
	wal      *walStore
	leaseKey string
	owner    string // unique per process, identifies the lease holder
	leaseTTL time.Duration

	flushDelay time.Duration // drain at least this often...
	soft       int           // ...or as soon as the WAL reaches this many points
	maxPoints  int           // cap of points per ClickHouse insert

	// write persists a batch of WAL entries to ClickHouse (registers series +
	// inserts points). Injected so the loop stays backend-agnostic.
	write func(ctx context.Context, entries []walEntry) error

	// reachable reports whether ClickHouse currently has a reachable host (from the
	// routing health monitor, so it is cheap). While it returns false the leader
	// skips draining entirely instead of reading the WAL only to fail the write.
	// New always sets it (from Conn); nil, in unit tests only, means always
	// reachable.
	reachable func() bool
	// ready reports whether ClickHouse currently has a ready host (reachable, with
	// every expected table, not lagging). When it turns true again, the failure the
	// drainer was backing off from (e.g. a missing table) is likely fixed, so it
	// retries right away. New always sets it (from Conn); nil, in unit tests only,
	// means always ready.
	ready func() bool

	metrics *metrics
	logger  zerolog.Logger

	// The state observed by the loop, read by the status page (see state).
	leader atomic.Bool
	// lastDrained is when a drain cycle last caught up with the WAL (unix nanoseconds, 0 if never).
	lastDrained atomic.Int64
	errMu       sync.Mutex
	lastErr     string
	lastErrAt   time.Time
}

// drainerState is a snapshot of the drainer state.
type drainerState struct {
	leader      bool
	lastDrained time.Time
	lastErr     string
	lastErrAt   time.Time
}

func (d *walDrainer) state() drainerState {
	st := drainerState{leader: d.leader.Load()}

	if ns := d.lastDrained.Load(); ns != 0 {
		st.lastDrained = time.Unix(0, ns)
	}

	d.errMu.Lock()
	st.lastErr, st.lastErrAt = d.lastErr, d.lastErrAt
	d.errMu.Unlock()

	return st
}

// noteError records the last drain error, for the status page.
func (d *walDrainer) noteError(msg string, err error) {
	d.errMu.Lock()
	defer d.errMu.Unlock()

	d.lastErr = msg + ": " + err.Error()
	d.lastErrAt = time.Now()
}

// clearPauseError drops the "WAL drain paused" error once the drain resumes, so
// the status page doesn't keep reporting a pause that is over. Other errors are
// kept.
func (d *walDrainer) clearPauseError() {
	d.errMu.Lock()
	defer d.errMu.Unlock()

	if d.lastErr == drainPausedErrMsg+": "+errClickHouseUnreachable.Error() {
		d.lastErr, d.lastErrAt = "", time.Time{}
	}
}

// run is the drainer loop. It returns when ctx is done, releasing the lease if held
// so another node can take over promptly.
func (d *walDrainer) run(ctx context.Context) {
	ticker := time.NewTicker(drainPollInterval)
	defer ticker.Stop()

	var (
		leader    bool
		lastDrain time.Time
		// failures counts consecutive failed drain cycles; no drain is attempted
		// before retryAt (see drainRetryBackoff).
		failures int
		retryAt  time.Time
		// paused is true while draining is skipped because ClickHouse is unreachable.
		paused bool
		// wasReady is the ready state seen at the previous leader tick.
		wasReady = true
		// recoveryClearsBackoff tells whether the pending backoff may be dropped when
		// ClickHouse recovers (a host reachable or ready again): true when the last
		// failed drain ran while no host was ready (the outage explains it), or when
		// ClickHouse looked healthy since that failure (the outage came later). It is
		// false right after a failure on a healthy-looking ClickHouse: that failure
		// can itself cause the outage (routing demotes the host on a connection error
		// and re-probes it, often ready again within seconds), and dropping the
		// backoff on that "recovery" would retry an overloaded ClickHouse every few
		// seconds forever.
		recoveryClearsBackoff = true
	)

	// The lease is NOT released here on exit: run only exits during Close, which
	// immediately calls finalDrain — that flushes the WAL using the still-held lease
	// and releases it at the end (releasing here would force finalDrain to re-acquire
	// and race a takeover). A crash instead of a clean Close lets the lease lapse on
	// its TTL, the normal safety net.

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		held := false

		if h, err := d.wal.client.LeaseAcquire(ctx, d.leaseKey, d.owner, d.leaseTTL); err != nil {
			d.logger.Warn().Err(err).Msg("acquire ClickHouse WAL drainer lease")
		} else {
			held = h
		}

		// Log both transitions: an error above (or another node taking the lease)
		// leaves held=false, so a silent leadership loss is logged here too.
		switch {
		case held && !leader:
			d.logger.Info().Msg("became ClickHouse WAL drainer (leader)")
			d.metrics.WALDrainerIsLeader.Set(1)
		case !held && leader:
			d.logger.Info().Msg("no longer the ClickHouse WAL drainer (lease lost or taken over by another node)")
			d.metrics.WALDrainerIsLeader.Set(0)
		}

		leader = held
		d.leader.Store(held)

		// Publish the WAL length (buffered points) every tick (every node observes the
		// same shared list), so the gauge reflects drains, not just this node's appends.
		walLen, err := d.wal.Len(ctx)
		if err != nil {
			d.logger.Warn().Err(err).Msg("read WAL length")

			continue
		}

		d.metrics.WALLength.Set(float64(walLen))

		if !leader {
			continue
		}

		reachable := d.reachable == nil || d.reachable()
		ready := d.ready == nil || d.ready()

		// ClickHouse recovered: a host is reachable again after a pause, or ready
		// again (e.g. a missing table was restored). Retry now rather than waiting
		// out a backoff of up to drainMaxRetryBackoff, unless the outage may have
		// been caused by our own failed drain (see recoveryClearsBackoff). The
		// failure count is kept, so a failure right after recovery still backs off.
		if ((reachable && paused) || (ready && !wasReady)) && recoveryClearsBackoff {
			retryAt = time.Time{}
		}

		wasReady = ready

		// Don't drain while no ClickHouse host is reachable: the cycle would read and
		// decode up to maxPoints entries from the WAL only to fail at the write.
		if !reachable {
			if !paused {
				d.logger.Warn().Int64("wal_points", walLen).
					Msg("no reachable ClickHouse host; pausing WAL drain until one is reachable again")
				d.noteError(drainPausedErrMsg, errClickHouseUnreachable)
			}

			paused = true

			continue
		}

		if paused {
			d.logger.Info().Int64("wal_points", walLen).Msg("ClickHouse reachable again; resuming WAL drain")
			d.clearPauseError()

			paused = false
		}

		if ready {
			recoveryClearsBackoff = true
		}

		if time.Now().Before(retryAt) {
			continue
		}

		// Drain on the timer, or early once the WAL grows past the soft threshold.
		// The timer check allows half a poll interval of slack: we only re-check
		// every drainPollInterval, and lastDrain is recorded just after a drain (a
		// hair past a tick), so a strict `>= flushDelay` would never be true at the
		// tick nearest flushDelay and would always round the effective period UP to
		// the next tick (a 5s delay polled at 1s drains every ~6s). The half-poll
		// slack centers the sampling error so the average period is flushDelay.
		if time.Since(lastDrain) < d.flushDelay-drainPollInterval/2 && walLen < int64(d.soft) {
			continue
		}

		trimmed, err := d.drainCycle(ctx, false)
		if ctx.Err() != nil {
			return // shutting down (not a drain failure): Close runs finalDrain next
		}

		if err != nil {
			// If a host was ready when this drain started, the outage that may follow
			// can be caused by this very failure (see recoveryClearsBackoff).
			recoveryClearsBackoff = !ready

			if trimmed > 0 {
				// ClickHouse accepted part of the backlog before this error, so it is
				// working: restart the backoff instead of escalating it, or a large
				// backlog with occasional insert errors would drain only every 30s.
				failures = 0
			}

			failures++
			backoff := drainRetryBackoff(failures)
			retryAt = time.Now().Add(backoff)

			d.logger.Debug().Int("consecutive_failures", failures).Dur("retry_in", backoff).
				Msg("WAL drain failed, backing off")
		} else {
			failures, retryAt = 0, time.Time{}
		}

		lastDrain = time.Now()
	}
}

// drainCycle writes the WAL to ClickHouse in maxPoints-sized inserts (or until
// leadership/ctx is lost). With untilEmpty it loops until the WAL is empty;
// otherwise it stops after the first partial batch: under continuous ingestion
// the WAL is rarely empty, and looping would insert, one tiny part each, the few
// points appended during the previous insert. It refreshes the lease each
// iteration so a long backlog drain doesn't let it lapse, and fences the trim on
// still holding the lease so a lost-leadership mid-insert never trims
// not-yet-persisted entries.
//
// It returns how many entries it wrote and trimmed, and the error that stopped it
// early (peek, write or trim failure, or ctx), so the caller can back off before
// retrying. Losing the lease is not an error.
func (d *walDrainer) drainCycle(ctx context.Context, untilEmpty bool) (int, error) {
	trimmed := 0

	for ctx.Err() == nil {
		held, err := d.wal.client.LeaseAcquire(ctx, d.leaseKey, d.owner, d.leaseTTL)
		if err != nil {
			return trimmed, err
		}

		if !held {
			return trimmed, nil // not (or no longer) the leader: nothing failed on our side
		}

		entries, err := d.wal.Peek(ctx, d.maxPoints)
		if err != nil {
			d.logger.Warn().Err(err).Msg("peek WAL")
			d.noteError("peek WAL", err)

			return trimmed, err
		}

		if len(entries) == 0 {
			d.lastDrained.Store(time.Now().UnixNano())

			return trimmed, nil // WAL drained
		}

		if err := d.write(ctx, entries); err != nil {
			d.logger.Warn().Err(err).Msg("write WAL batch to ClickHouse")
			d.noteError("write WAL batch to ClickHouse", err)

			return trimmed, err // leave the entries in the WAL, retry after a backoff
		}

		// Fence: only trim if we still hold the lease. LeaseHeld (not LeaseAcquire)
		// so a lease that lapsed during the insert — and is now free — is not silently
		// re-granted to us: another node may already have re-drained and trimmed the
		// same head, and trimming again would drop its not-yet-persisted entries. It
		// also refreshes the TTL, closing the window between this check and the Trim.
		// On a lost lease we skip the trim and let the new leader re-drain — duplicate
		// rows are deduplicated on read.
		held, err = d.wal.client.LeaseHeld(ctx, d.leaseKey, d.owner, d.leaseTTL)
		if err != nil || !held {
			d.logger.Warn().Err(err).Msg("lost drainer lease during insert; skipping trim (entries will be re-drained)")

			return trimmed, err // nil when the lease was lost: not a failure, no backoff
		}

		if err := d.wal.Trim(ctx, len(entries)); err != nil {
			d.logger.Warn().Err(err).Msg("trim WAL")
			d.noteError("trim WAL", err)

			return trimmed, err
		}

		trimmed += len(entries)

		if !untilEmpty && len(entries) < d.maxPoints {
			d.lastDrained.Store(time.Now().UnixNano())

			return trimmed, nil // caught up; points appended since wait for the next cycle
		}
	}

	return trimmed, ctx.Err()
}

// finalDrain flushes the WAL to ClickHouse during a clean shutdown, after the
// periodic run loop has stopped. It reuses drainCycle, which acquires the lease
// first, so it never races a still-active leader on another node: in Redis mode a
// node that is not (or no longer) the leader no-ops and lets the real leader drain
// the shared WAL; in in-memory mode this process is the sole owner and always
// drains fully, leaving the data only in ClickHouse. It is bounded by ctx (the
// shutdown deadline).
//
// It always releases the lease before returning — including the empty-WAL fast
// path — so a takeover node acquires it immediately instead of waiting out the TTL.
func (d *walDrainer) finalDrain(ctx context.Context) {
	defer d.releaseLease() //nolint:contextcheck

	before, err := d.wal.Len(ctx)
	if err != nil {
		d.logger.Warn().Err(err).Msg("read WAL length before shutdown drain")
	} else if before == 0 {
		return // nothing buffered
	}

	if before > 0 {
		d.logger.Info().Int64("points", before).Msg("draining ClickHouse WAL before shutdown")
	}

	_, _ = d.drainCycle(ctx, true) // already logged; what remains is reported below

	// Warn if anything remains (drain failed, lost/never held the lease, or the
	// shutdown deadline hit) — with the in-memory WAL those points are now lost.
	if after, err := d.wal.Len(ctx); err == nil && after > 0 {
		d.logger.Warn().Int64("remaining_points", after).
			Msg("ClickHouse WAL not fully drained at shutdown; buffered points remain (lost if the WAL is in-memory)")
	}
}

// releaseLease best-effort releases the lease on shutdown, bounded by its own
// timeout since ctx is already done by then.
func (d *walDrainer) releaseLease() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := d.wal.client.LeaseRelease(ctx, d.leaseKey, d.owner); err != nil {
		d.logger.Warn().Err(err).Msg("release ClickHouse WAL drainer lease")
	}
}
