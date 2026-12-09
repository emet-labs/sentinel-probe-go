package emission_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/emet-labs/sentinel-probe-go/emission"
	"github.com/emet-labs/sentinel-probe-go/otlp"
)

const epochE uint64 = 1_794_000_000_000

// manualClock is an injected clock; no test reads the wall clock.
type manualClock struct {
	mu sync.Mutex
	ms int64
}

func (c *manualClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.UnixMilli(c.ms)
}

func (c *manualClock) set(ms int64) {
	c.mu.Lock()
	c.ms = ms
	c.mu.Unlock()
}

func newAllocator(t *testing.T, clock *manualClock, epoch, previous *uint64) *emission.SequenceAllocator {
	t.Helper()
	allocator, err := emission.NewSequenceAllocator(emission.SequenceOptions{Now: clock.now, Epoch: epoch, PreviousEpoch: previous})
	if err != nil {
		t.Fatal(err)
	}
	return allocator
}

func allocate(t *testing.T, allocator *emission.SequenceAllocator) emission.Slot {
	t.Helper()
	slot, err := allocator.Allocate()
	if err != nil {
		t.Fatal(err)
	}
	return slot
}

func ptr(value uint64) *uint64 { return &value }

func sequenceCode(err error) string {
	var sequence *emission.SequenceError
	if errors.As(err, &sequence) {
		return sequence.Code
	}
	return ""
}

func TestSequenceEpochFromClockAndOverride(t *testing.T) {
	clock := &manualClock{ms: int64(epochE)}
	allocator := newAllocator(t, clock, nil, nil)
	if got := allocate(t, allocator); got != (emission.Slot{Epoch: epochE, Number: 1}) {
		t.Fatalf("first slot = %+v", got)
	}
	if got := allocate(t, allocator); got != (emission.Slot{Epoch: epochE, Number: 2}) {
		t.Fatalf("second slot = %+v", got)
	}
	if allocator.HighestAllocated() != 2 || allocator.Epoch() != epochE {
		t.Fatalf("highest %d epoch %d", allocator.HighestAllocated(), allocator.Epoch())
	}
	override := newAllocator(t, clock, ptr(42), nil)
	if got := allocate(t, override); got != (emission.Slot{Epoch: 42, Number: 1}) {
		t.Fatalf("override slot = %+v", got)
	}
}

func TestSequenceRestartContract(t *testing.T) {
	clock := &manualClock{ms: int64(epochE - 60_000)}
	if got := newAllocator(t, clock, nil, ptr(epochE)).Epoch(); got != epochE+1 {
		t.Fatalf("clock behind: epoch %d", got)
	}
	clock.set(int64(epochE + 60_000))
	if got := newAllocator(t, clock, nil, ptr(epochE)).Epoch(); got != epochE+60_000 {
		t.Fatalf("clock ahead: epoch %d", got)
	}
	for _, epoch := range []uint64{100, 99} {
		_, err := emission.NewSequenceAllocator(emission.SequenceOptions{Now: clock.now, Epoch: ptr(epoch), PreviousEpoch: ptr(100)})
		if sequenceCode(err) != emission.SequenceEpochNotGreater {
			t.Fatalf("override %d: err = %v", epoch, err)
		}
	}
	if got := newAllocator(t, clock, ptr(101), ptr(100)).Epoch(); got != 101 {
		t.Fatalf("override above previous: %d", got)
	}
}

func TestSequenceCompleteThroughIsTheContiguousExportedPrefix(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	one, two, three := allocate(t, allocator), allocate(t, allocator), allocate(t, allocator)
	allocator.MarkExported(three)
	expectDeclared(t, allocator, 3, 0)
	allocator.MarkExported(one)
	expectDeclared(t, allocator, 3, 1)
	allocator.MarkFailed(two)
	expectDeclared(t, allocator, 3, 1)
	allocator.MarkExported(two)
	expectDeclared(t, allocator, 3, 3)
}

func TestSequenceFilteredSlotsDoNotAdvance(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	slots := make([]emission.Slot, 6)
	for i := range slots {
		slots[i] = allocate(t, allocator)
	}
	allocator.MarkFiltered(slots[3], 4)
	allocator.MarkFiltered(slots[1], 4)
	allocator.MarkFiltered(slots[2], 4)
	allocator.MarkFiltered(slots[4], 5)
	allocator.MarkExported(slots[0])
	allocator.MarkExported(slots[5])
	allocator.MarkExported(slots[1]) // filtered is terminal
	declared := allocator.Declaration()
	want := []otlp.FilteredRange{{First: 2, Last: 4, FilterEpoch: 4}, {First: 5, Last: 5, FilterEpoch: 5}}
	if declared.CompleteThrough != 1 || fmt.Sprint(declared.Filtered) != fmt.Sprint(want) {
		t.Fatalf("declaration = %+v", declared)
	}
}

func TestSequenceIgnoresUnknownAndTerminalMarks(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	one := allocate(t, allocator)
	allocator.MarkExported(emission.Slot{Epoch: epochE, Number: 2})
	allocator.MarkExported(emission.Slot{Epoch: epochE + 1, Number: 1})
	allocator.MarkFiltered(emission.Slot{Epoch: epochE, Number: 0}, 1)
	expectDeclared(t, allocator, 1, 0)
	allocator.MarkExported(one)
	allocator.MarkFailed(one)
	allocator.MarkFiltered(one, 3)
	declared := allocator.Declaration()
	if declared.CompleteThrough != 1 || len(declared.Filtered) != 0 {
		t.Fatalf("declaration = %+v", declared)
	}
}

func TestSequenceDeclareSealsAndTheNextAllocationRolls(t *testing.T) {
	clock := &manualClock{ms: int64(epochE)}
	allocator := newAllocator(t, clock, nil, nil)
	allocator.MarkExported(allocate(t, allocator))
	allocator.Declaration() // read-only
	if got := allocate(t, allocator); got.Epoch != epochE || got.Number != 2 {
		t.Fatalf("declaration() sealed: %+v", got)
	}
	allocator.MarkExported(emission.Slot{Epoch: epochE, Number: 2})
	if declared := allocator.Declare(0); declared.LastEmitted != 2 || declared.CompleteThrough != 2 || declared.Previous != nil {
		t.Fatalf("declare = %+v", declared)
	}
	if allocator.Epoch() != epochE {
		t.Fatal("the roll is lazy")
	}
	if got := allocate(t, allocator); got != (emission.Slot{Epoch: epochE + 1, Number: 1}) {
		t.Fatalf("rolled slot = %+v", got)
	}
	declared := allocator.Declaration()
	zero := int64(0)
	if p := declared.Previous; p == nil || p.Epoch != epochE || p.LastEmitted != 2 || p.CompleteThrough != 2 ||
		p.Attempted != 2 || p.PredecessorEpoch != nil || p.SealedAt == nil || *p.SealedAt != zero || !p.Superseded {
		t.Fatalf("previous = %+v", declared.Previous)
	}
	clock.set(int64(epochE + 60_000))
	allocator.MarkExported(emission.Slot{Epoch: epochE + 1, Number: 1})
	allocator.Declare(0)
	if got := allocate(t, allocator); got.Epoch != epochE+60_000 {
		t.Fatalf("roll takes the clock when ahead: %+v", got)
	}
}

func TestSequenceOpenDeclareDoesNotSealButAFreshEpochDoes(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocate(t, allocator)
	allocator.Declare(0)
	if got := allocate(t, allocator); got.Epoch != epochE || got.Number != 2 {
		t.Fatalf("open declare sealed: %+v", got)
	}
	fresh := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	if declared := fresh.Declare(0); declared.LastEmitted != 0 || declared.CompleteThrough != 0 {
		t.Fatalf("fresh = %+v", declared)
	}
	if got := allocate(t, fresh); got.Epoch != epochE+1 {
		t.Fatalf("(0, 0) did not seal: %+v", got)
	}
}

func TestSequenceRefusesToWrap(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, ptr(emission.SequenceMax), nil)
	allocator.Declare(0)
	if _, err := allocator.Allocate(); sequenceCode(err) != emission.SequenceOverflow {
		t.Fatalf("err = %v", err)
	}
	if _, err := emission.NewSequenceAllocator(emission.SequenceOptions{Epoch: ptr(emission.SequenceMax + 1)}); sequenceCode(err) != emission.SequenceOverflow {
		t.Fatalf("err = %v", err)
	}
}

// N workers allocate and export while one declares in a loop. Every slot is
// unique, and no slot belongs to an epoch whose close was declared earlier.
func TestSequenceConcurrentAllocateAndDeclare(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	const workers, perWorker = 8, 400
	var closedMu sync.Mutex
	closed := map[uint64]bool{}
	stop := make(chan struct{})
	declarer := make(chan struct{})
	go func() {
		defer close(declarer)
		for {
			select {
			case <-stop:
				return
			default:
			}
			declared := allocator.Declare(0)
			if declared.CompleteThrough == declared.LastEmitted {
				closedMu.Lock()
				closed[declared.Epoch] = true
				closedMu.Unlock()
			}
		}
	}()
	results := make(chan emission.Slot, workers*perWorker)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				closedMu.Lock()
				snapshot := make(map[uint64]bool, len(closed))
				for epoch := range closed {
					snapshot[epoch] = true
				}
				closedMu.Unlock()
				slot, err := allocator.Allocate()
				if err != nil {
					t.Error(err)
					return
				}
				if snapshot[slot.Epoch] {
					t.Errorf("slot %+v allocated in an epoch already declared closed", slot)
				}
				allocator.MarkExported(slot)
				results <- slot
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-declarer
	close(results)
	seen := map[emission.Slot]bool{}
	for slot := range results {
		if seen[slot] {
			t.Fatalf("duplicate slot %+v", slot)
		}
		seen[slot] = true
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("slots = %d", len(seen))
	}
}

func expectDeclared(t *testing.T, allocator *emission.SequenceAllocator, last, complete uint64) {
	t.Helper()
	declared := allocator.Declaration()
	if declared.LastEmitted != last || declared.CompleteThrough != complete {
		t.Fatalf("declared (%d, %d), want (%d, %d)", declared.LastEmitted, declared.CompleteThrough, last, complete)
	}
}

// Epoch-chain obligations C1-C7 of formal/wire-spec.md (ADR-0024 amendment).

func TestEpochChainRollLinksPredecessorAndKeepsTheClosingDeclaration(t *testing.T) {
	clock := &manualClock{ms: int64(epochE)}
	allocator := newAllocator(t, clock, nil, nil)
	first := allocate(t, allocator)
	allocator.MarkExported(first)
	closed := allocator.Declare(1_000) // C2: the sealing declaration
	if closed.SealedAt == nil || *closed.SealedAt != 1_000 || closed.PredecessorEpoch != nil {
		t.Fatalf("closing declaration = %+v", closed)
	}
	second := allocate(t, allocator) // C3: the roll
	if second.Epoch <= first.Epoch {
		t.Fatalf("epoch did not grow: %+v", second)
	}
	declared := allocator.Declaration()
	if declared.PredecessorEpoch == nil || *declared.PredecessorEpoch != first.Epoch || declared.SealedAt != nil || declared.Superseded {
		t.Fatalf("second epoch = %+v", declared.EpochDeclaration)
	}
	p := declared.Previous
	if p == nil || !p.Superseded || p.Epoch != first.Epoch || p.SealedAt == nil || *p.SealedAt != 1_000 ||
		p.PredecessorEpoch != nil || p.LastEmitted != 1 || p.CompleteThrough != 1 || p.Attempted != 1 {
		t.Fatalf("previous = %+v", p)
	}
	// Sealing the second epoch later, and rolling a third, keeps the chain walkable.
	allocator.MarkExported(second)
	allocator.Declare(2_000)
	third := allocate(t, allocator)
	chain := allocator.Declaration()
	if *chain.PredecessorEpoch != second.Epoch || *chain.Previous.PredecessorEpoch != first.Epoch || third.Epoch <= second.Epoch {
		t.Fatalf("chain = %+v / %+v", chain.EpochDeclaration, chain.Previous)
	}
}

func TestEpochChainResendReturnsTheOriginalValuesEveryTime(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocator.NoteAttempt()
	allocator.MarkExported(allocate(t, allocator))
	allocator.Declare(1_000)
	allocator.Declare(9_000) // an idle re-declaration must not move sealed_at (C2, C3)
	allocator.NoteAttempt()
	allocate(t, allocator)
	for i := int64(0); i < 3; i++ {
		allocator.Declare(10_000 + i)
		p := allocator.Declaration().Previous
		if p == nil || *p.SealedAt != 1_000 || p.Attempted != 1 || p.LastEmitted != 1 || p.CompleteThrough != 1 || !p.Superseded {
			t.Fatalf("re-send %d = %+v", i, p)
		}
	}
}

func TestEpochChainSealedAtIsConstantAcrossIdleRedeclarations(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	if open := allocator.Declare(0); open.SealedAt == nil {
		t.Fatal("a fresh empty epoch closes on its first declaration")
	}
	first := *allocator.Declare(5).SealedAt
	for at := int64(10); at < 50; at += 10 {
		if got := allocator.Declare(at).SealedAt; got == nil || *got != first {
			t.Fatalf("sealed_at moved: %v want %d", got, first)
		}
	}
	// An open epoch carries no sealed_at.
	open := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	open.NoteAttempt()
	allocate(t, open)
	if declared := open.Declare(7); declared.SealedAt != nil {
		t.Fatalf("open epoch sealed_at = %d", *declared.SealedAt)
	}
}

func TestEpochChainAttemptedCountsHookEntriesBeforeAllocation(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocator.NoteAttempt()
	allocate(t, allocator)
	allocator.NoteAttempt() // a hook entry that fails before Allocate: the lost attempt
	allocator.NoteAttempt()
	declared := allocator.Declaration()
	if declared.LastEmitted != 1 || declared.Attempted != 3 {
		t.Fatalf("attempted %d must exceed last_emitted %d", declared.Attempted, declared.LastEmitted)
	}
	// Allocate itself never counts.
	allocate(t, allocator)
	if got := allocator.Declaration().Attempted; got != 3 {
		t.Fatalf("Allocate counted an attempt: %d", got)
	}
}

func TestEpochChainLostAttemptAcrossASealRollsAndIsCountedInTheNewEpoch(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocator.NoteAttempt()
	slot := allocate(t, allocator)
	allocator.MarkExported(slot)
	allocator.Declare(1_000) // sealed: attempted == last_emitted == 1
	allocator.NoteAttempt()  // C1: rolls like Allocate would, then counts; Allocate never follows
	declared := allocator.Declaration()
	if declared.Epoch <= slot.Epoch || declared.LastEmitted != 0 || declared.Attempted != 1 {
		t.Fatalf("lost attempt = %+v", declared.EpochDeclaration)
	}
	if declared.PredecessorEpoch == nil || *declared.PredecessorEpoch != slot.Epoch {
		t.Fatalf("predecessor = %v", declared.PredecessorEpoch)
	}
	if p := declared.Previous; p == nil || p.Attempted != 1 || p.LastEmitted != 1 || *p.SealedAt != 1_000 {
		t.Fatalf("sealed epoch must stay intact: %+v", p)
	}
}

// C2 amended 2026-11-15: an epoch seals only when attempted == last_emitted.

func TestEpochChainHeartbeatBetweenNoteAttemptAndAllocateDoesNotSeal(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocator.NoteAttempt() // a hook entry begun, Allocate pending
	during := allocator.Declare(1_000)
	if during.SealedAt != nil || during.Attempted != 1 || during.LastEmitted != 0 || during.CompleteThrough != 0 {
		t.Fatalf("declaration between NoteAttempt and Allocate = %+v", during.EpochDeclaration)
	}
	slot, err := allocator.Allocate()
	if err != nil || slot.Epoch != during.Epoch {
		t.Fatalf("the pending Allocate left the epoch: %+v, %v", slot, err)
	}
	if after := allocator.Declare(2_000); after.SealedAt != nil {
		t.Fatalf("sealed with a slot in flight: %+v", after.EpochDeclaration)
	}
}

func TestEpochChainStaysOpenWithCompleteThroughEqualLastWhileAttemptedAboveLast(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocator.NoteAttempt()
	first := allocate(t, allocator)
	allocator.NoteAttempt() // second entry pending
	allocator.MarkExported(first)
	open := allocator.Declare(1_000)
	if open.CompleteThrough != 1 || open.LastEmitted != 1 || open.Attempted != 2 || open.SealedAt != nil {
		t.Fatalf("open row = %+v", open.EpochDeclaration)
	}
	second, err := allocator.Allocate()
	if err != nil || second != (emission.Slot{Epoch: first.Epoch, Number: 2}) {
		t.Fatalf("second slot = %+v, %v", second, err)
	}
	// The epoch seals on the first declaration after the pending Allocate completed.
	allocator.MarkExported(second)
	closed := allocator.Declare(3_000)
	if closed.SealedAt == nil || *closed.SealedAt != 3_000 || closed.Attempted != closed.LastEmitted {
		t.Fatalf("closing row = %+v", closed.EpochDeclaration)
	}
}

func TestEpochChainALostAttemptKeepsTheEpochOpenSoASealedEpochNeverHasAttemptedAboveLast(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocator.NoteAttempt()
	slot := allocate(t, allocator)
	allocator.NoteAttempt() // fails before Allocate, forever
	allocator.MarkExported(slot)
	for range 3 {
		d := allocator.Declare(1_000)
		if d.SealedAt != nil || d.Attempted <= d.LastEmitted {
			t.Fatalf("lost attempt sealed or vanished: %+v", d.EpochDeclaration)
		}
	}
}

func TestEpochChainAnIdleEpochWithNoAttemptsStillSeals(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	if d := allocator.Declare(5); d.SealedAt == nil || *d.SealedAt != 5 {
		t.Fatalf("idle epoch not sealed: %+v", d.EpochDeclaration)
	}
}

func TestEpochChainRestartSetsPredecessorOnlyWhenPreviousEpochIsPersisted(t *testing.T) {
	clock := &manualClock{ms: int64(epochE)}
	with := newAllocator(t, clock, nil, ptr(uint64(500)))
	if got := with.Declaration().PredecessorEpoch; got == nil || *got != 500 {
		t.Fatalf("predecessor = %v", got)
	}
	without := newAllocator(t, clock, nil, nil)
	if got := without.Declaration().PredecessorEpoch; got != nil {
		t.Fatalf("an unknown predecessor must be absent, got %d", *got)
	}
	// C4: attempted is not carried across a restart.
	old := newAllocator(t, clock, nil, nil)
	old.NoteAttempt()
	old.NoteAttempt()
	restarted := newAllocator(t, clock, nil, ptr(old.Epoch()))
	if got := restarted.Declaration().Attempted; got != 0 {
		t.Fatalf("attempted survived a restart: %d", got)
	}
}

func TestEpochChainAttemptedNeverFallsBelowLastEmitted(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	allocate(t, allocator) // a host-reserved slot, no NoteAttempt
	if d := allocator.Declaration(); d.Attempted < d.LastEmitted {
		t.Fatalf("attempted %d < last_emitted %d", d.Attempted, d.LastEmitted)
	}
}

func TestEpochChainNoteAttemptOnAnExhaustedEpochStillCounts(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, ptr(emission.SequenceMax), nil)
	allocator.Declare(1) // sealed, and no successor epoch exists
	allocator.NoteAttempt()
	if got := allocator.Declaration().Attempted; got != 1 {
		t.Fatalf("attempted = %d", got)
	}
}

func TestEpochChainConcurrentNoteAttemptAndDeclareKeepTheInvariant(t *testing.T) {
	allocator := newAllocator(t, &manualClock{ms: int64(epochE)}, nil, nil)
	var group sync.WaitGroup
	for w := 0; w < 6; w++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := 0; i < 300; i++ {
				allocator.NoteAttempt()
				if i%3 != 0 { // some hook entries fail before Allocate
					slot, err := allocator.Allocate()
					if err == nil {
						allocator.MarkExported(slot)
					}
				}
				d := allocator.Declare(int64(i))
				if d.Attempted < d.LastEmitted || (d.SealedAt != nil && d.CompleteThrough != d.LastEmitted) {
					t.Errorf("declaration = %+v", d.EpochDeclaration)
					return
				}
			}
		}()
	}
	group.Wait()
}
