package shelf_test

import (
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

var (
	onlySeed           = flag.Uint64("seed", 0, "run the simulation only with this seed")
	firstSeed          = flag.Uint64("first", uint64(time.Now().UnixNano())>>10, "the seed with which the simulation starts, by default a new one")
	simulationDuration = flag.Duration("duration", 2*time.Second, "how long each simulation looks for mistakes")
)

// simulate runs rounds with different seeds until the time is over. Only one goroutine uses the disk of a round, unless the round
// starts others, so a seed always does the same.
func simulate(t *testing.T, round func(seed uint64) error) (rounds uint64) {
	t.Helper()
	if *onlySeed != 0 {
		if err := round(*onlySeed); err != nil {
			t.Errorf("seed %d: %v", *onlySeed, err)
		}
		return 1
	}
	var started atomic.Uint64
	var group sync.WaitGroup
	end := time.Now().Add(*simulationDuration)
	for range max(1, runtime.NumCPU()/2-1) {
		group.Go(func() {
			for time.Now().Before(end) && !t.Failed() {
				seed := *firstSeed + started.Add(1)
				if err := round(seed); err != nil {
					t.Errorf("seed %d: %v", seed, err)
				}
			}
		})
	}
	group.Wait()
	return started.Load()
}

// history has the documents after each write of one user. The first entry is the beginning.
type history struct {
	states []map[string]string
	// numbers are those of the writes in the shelf.
	numbers []uint64
	// done is the last write that returned no error, and confirmed the last one that is known to be on the drive. At most one write
	// is behind done, and nobody knows whether it counts.
	done, confirmed int
	// hasReturned says that the last write returned an error, so its caller knows that it may not count. Otherwise the program was
	// stopped before it returned.
	hasReturned bool
	// isWritten says that this error came from the flush after the write. Nobody knows then whether it counts.
	isWritten bool
	// damagedAt is the last write before something was damaged. Later ones must stay readable.
	damagedAt int
}

func (h *history) last() map[string]string { return h.states[len(h.states)-1] }

// begin forgets everything before a state that is on the drive.
func (h *history) begin(state map[string]string) {
	*h = history{states: []map[string]string{state}, numbers: []uint64{0}}
}

// goOnFrom does the same for one of the known states.
func (h *history) goOnFrom(index int) {
	*h = history{states: []map[string]string{h.states[index]}, numbers: []uint64{h.numbers[index]}}
}

// observe notes what the shelf knows to be flushed. It must be right even if the program is stopped just now.
func (h *history) observe(s *shelf.Shelf) {
	for flushed := s.LastFlushed(); h.confirmed < h.done && h.numbers[h.confirmed+1] <= flushed; {
		h.confirmed++
	}
}

// at returns the last write that counts after opening the shelf again, whose last change has this number.
func (h *history) at(last uint64) (index int) {
	for index = len(h.states) - 1; index > 0 && h.numbers[index] > last; index-- {
	}
	return index
}

// reached does the same, and the documents that are found must be those of that state.
func (h *history) reached(known found) (index int, err error) {
	index = h.at(known.last)
	if err := known.compare(h.states[index]); err != nil {
		return 0, fmt.Errorf("after write %d (%d in the shelf): %w", index, known.last, err)
	}
	return index, nil
}

// earliest returns the oldest write that may be the last one after a crash.
func (h *history) earliest(isPowerFailure bool) int {
	if isPowerFailure {
		return h.confirmed
	}
	return h.done
}

// found has what a program learns about the documents.
type found struct {
	documents  map[string]string
	unreadable map[string]bool
	// isDamaged says that others can be missing too.
	isDamaged bool
	// last is the number of the last change of a document.
	last uint64
}

// compare returns an error if a document that is not unreadable differs from the state.
func (f found) compare(state map[string]string) error {
	for number := range documentCount {
		id := documentID(number)
		data, exists := f.documents[id]
		wanted, isWanted := state[id]
		if !f.unreadable[id] && (exists != isWanted || data != wanted) {
			return fmt.Errorf("%s is %t %.20q, want %t %.20q", id, exists, data, isWanted, wanted)
		}
	}
	return nil
}

// expectSame returns an error if another program found something else in the same files.
func (f found) expectSame(other found) error {
	for number := range documentCount {
		id := documentID(number)
		data, exists := f.documents[id]
		otherData, otherExists := other.documents[id]
		if data != otherData || exists != otherExists || f.unreadable[id] != other.unreadable[id] {
			return fmt.Errorf("%s is %t %.20q, unreadable %t, and for another program %t %.20q, unreadable %t",
				id, exists, data, f.unreadable[id], otherExists, otherData, other.unreadable[id])
		}
	}
	return nil
}

const documentCount = 30

func documentID(number int) string { return fmt.Sprint("document ", number) }

// readAll reads every document, and compares it with what Scan and After say.
func readAll(s *shelf.Shelf) (found, error) {
	last, err := s.LastChange()
	if err != nil {
		return found{}, err
	}
	result := found{documents: map[string]string{}, unreadable: map[string]bool{}, last: last}
	for number := range documentCount {
		id := documentID(number)
		document, err := s.Read(id)
		switch {
		case errors.Is(err, shelf.ErrUnreadable):
			result.unreadable[id] = true
		case err == nil:
			result.documents[id] = string(document.Data)
		case !errors.Is(err, shelf.ErrNotFound):
			return found{}, fmt.Errorf("reading %s: %w", id, err)
		}
	}
	scanned := map[string]string{}
	err = s.Scan(func() error { return nil }, func(document shelf.Document) error {
		scanned[document.ID] = string(document.Data)
		return nil
	})
	result.isDamaged = errors.Is(err, shelf.ErrUnreadable)
	if !result.isDamaged && (err != nil || len(result.unreadable) > 0 || !maps.Equal(scanned, result.documents)) {
		return found{}, fmt.Errorf("Scan found %d documents and %v, and Read found %d and %d unreadable ones", len(scanned), err, len(result.documents), len(result.unreadable))
	}
	listed := map[string]string{}
	for document, err := range s.After(0, "") {
		if err == nil {
			listed[document.ID] = string(document.Data)
		} else if !errors.Is(err, shelf.ErrUnreadable) {
			return found{}, fmt.Errorf("listing documents: %w", err)
		}
	}
	if !maps.Equal(listed, result.documents) {
		return found{}, fmt.Errorf("After found %d documents, and Read found %d", len(listed), len(result.documents))
	}
	return result, nil
}

// world is a simulated computer with a user who writes to a collection.
type world struct {
	random   *rand.Rand
	disk     *simulated.Disk
	settings shelf.Settings
	// memoryLimit and openFiles are those of the budget of each program.
	memoryLimit int64
	openFiles   int
	history     history
	// writes counts all writes, so that each has other data.
	writes int
	// isAnnounced says that there was a notice for the last write.
	isAnnounced bool
	// hasWork says that the shelf asked for Maintain, and work counts what that did.
	hasWork bool
	work    *replacements
	// earlier are the journals that were there when something was damaged.
	earlier []string
	// written has the documents that were changed after something was damaged, by programs that ended already.
	written map[string]bool
	// journaled are the documents with a confirmed write that a journal had when a data file was damaged.
	journaled []string
}

// replacements counts the data files and journals that took the place of others while programs ran.
type replacements struct{ splits, cleanings, followers, journals atomic.Uint64 }

func (r *replacements) String() string {
	return fmt.Sprintf("files were split %d times, cleaned %d times and followed %d times, and %d new journals started",
		r.splits.Load(), r.cleanings.Load(), r.followers.Load(), r.journals.Load())
}

// countJournal counts the current journal if it was another one the last time. Last is 0 at the beginning of a program.
func (r *replacements) countJournal(s *shelf.Shelf, last *uint64) {
	number := s.JournalNumber()
	if *last != 0 && number != 0 && number != *last {
		r.journals.Add(1)
	}
	*last = number
}

// expectSome fails the test if data files and journals were not replaced often enough to find mistakes. The numbers differ much from round to
// round, and a busy computer does only few rounds, so a small number of them proves nothing.
func (r *replacements) expectSome(t *testing.T, rounds uint64) {
	t.Helper()
	const enoughRounds = 50
	if rounds >= enoughRounds && (r.splits.Load() <= rounds/10 || r.cleanings.Load() <= rounds/10 || r.journals.Load() <= rounds) {
		t.Errorf("in %d rounds, %v", rounds, r)
	}
}

// maintain lets the shelf do its work, and counts what that was.
func (r *replacements) maintain(s *shelf.Shelf) error {
	before := s.Parts()
	err := s.Maintain()
	after, damaged := s.Parts(), s.DamagedFiles()
	for number, old := range before {
		if _, isInUse := after[number]; isInUse {
			continue
		}
		isSame := slices.Contains(slices.Collect(maps.Values(after)), old)
		switch {
		case slices.Contains(damaged, number):
			r.followers.Add(1)
		case isSame:
			r.cleanings.Add(1)
		default:
			r.splits.Add(1)
		}
	}
	return err
}

// allLimits let the few documents of the simulations fill many data files, or a few, or one.
var allLimits = []shelf.Limits{
	{Documents: 4, Bytes: 5000, OldBytes: 300}, {Documents: 4, Bytes: 5000, OldBytes: 300}, {Documents: 9, Bytes: 15_000, OldBytes: 100}, {},
}

func newWorld(seed, kind uint64, work *replacements) (*world, error) {
	w := &world{random: rand.New(rand.NewPCG(seed, kind)), work: work}
	w.disk = simulated.New(w.random)
	w.settings.Changed = func(string) { w.isAnnounced = true }
	w.settings.NeedsWork = func() { w.hasWork = true }
	w.settings.Limits = allLimits[w.random.IntN(len(allLimits))]
	w.settings.Limits.Journal = []int64{500, 3000, 10_000, 0}[w.random.IntN(4)]
	if w.random.IntN(2) == 0 {
		// Files are closed and opened, and indexes dropped and loaded, all the time.
		w.memoryLimit, w.openFiles = 1+w.random.Int64N(2000), 1+w.random.IntN(3)
	}
	w.settings.Keys = encryption.Plain{}
	if w.random.IntN(2) == 0 {
		keys, err := encryption.NewKeys("only for tests, 26 characters", fmt.Sprint(seed))
		if err != nil {
			return nil, err
		}
		w.settings.Keys = keys
	}
	w.history.begin(map[string]string{})
	return w, errors.Join(w.disk.CreateFolder("db"), w.disk.FlushFolder(""))
}

// start opens the collection as a new program does.
func (w *world) start() (*shelf.Shelf, error) {
	w.settings.Budget = shelf.NewBudget(w.memoryLimit, w.openFiles)
	return shelf.Open(w.disk, folder, w.settings)
}

// isExpected reports whether an error comes from what the simulation does to the disk.
func isExpected(err error) bool {
	return errors.Is(err, simulated.ErrStopped) || errors.Is(err, simulated.ErrFailed) || errors.Is(err, syscall.ENOSPC)
}

func (w *world) data() string {
	w.writes++
	size := 0
	if w.random.IntN(10) == 0 {
		size = w.random.IntN(6000)
	}
	return fmt.Sprint(w.writes, " ", strings.Repeat("x", size))
}

// use changes documents until enough was done or nothing can be changed any more. It returns only errors that must not happen.
func (w *world) use(s *shelf.Shelf, changes int) error {
	journal := s.JournalNumber()
	for range changes {
		w.work.countJournal(s, &journal)
		if w.random.IntN(8) == 0 {
			if err := s.Flush(); err != nil {
				w.history.observe(s)
				return w.checkEnd(s, err)
			}
			w.history.observe(s)
			if w.history.confirmed != w.history.done {
				return fmt.Errorf("Flush returned no error, and write %d of %d is confirmed", w.history.confirmed, w.history.done)
			}
		}
		isStopped, err := w.change(s)
		w.history.observe(s)
		if err != nil || isStopped {
			return err
		}
		if w.hasWork && w.random.IntN(2) == 0 || w.random.IntN(40) == 0 {
			w.hasWork = false
			err := w.work.maintain(s)
			w.history.observe(s)
			if errors.Is(err, shelf.ErrUnavailable) {
				return w.checkEnd(s, err)
			}
			if err != nil && !isExpected(err) {
				return fmt.Errorf("Maintain returned %w", err)
			}
		}
		if w.random.IntN(8) == 0 {
			if err := w.read(s); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkEnd returns an error unless this one ends the work for a reason that the simulation made.
func (w *world) checkEnd(s *shelf.Shelf, err error) error {
	if !errors.Is(err, shelf.ErrUnavailable) || !isExpected(err) {
		return fmt.Errorf("the collection cannot be changed any more: %w", err)
	}
	if _, err := s.Write(documentID(0), []byte("too late")); !errors.Is(err, shelf.ErrUnavailable) {
		return fmt.Errorf("after an error, Write returned %w, want ErrUnavailable", err)
	}
	return nil
}

func (w *world) change(s *shelf.Shelf) (isEnded bool, err error) {
	id := documentID(w.random.IntN(documentCount))
	before := w.history.last()
	after := maps.Clone(before)
	w.isAnnounced = false
	if _, exists := before[id]; exists && w.random.IntN(3) == 0 {
		delete(after, id)
		err = s.Delete(id)
	} else {
		data := w.data()
		after[id] = data
		_, err = s.Write(id, []byte(data))
	}
	// Finding damage can have used a number before the write.
	number := s.LastWrite()
	if !w.isAnnounced {
		number++
	}
	isUncertain := errors.Is(err, shelf.ErrUnavailable)
	switch {
	case w.isAnnounced != (err == nil) && !isUncertain:
		return false, fmt.Errorf("a write returned %w, and there was a notice: %t", err, w.isAnnounced)
	case err == nil || isUncertain:
		w.history.states = append(w.history.states, after)
		w.history.numbers = append(w.history.numbers, number)
	case !isExpected(err):
		return false, err
	}
	switch {
	case err == nil:
		w.history.done = len(w.history.states) - 1
	case isUncertain:
		w.history.hasReturned, w.history.isWritten = !errors.Is(err, simulated.ErrStopped), w.isAnnounced
		return true, w.checkEnd(s, err)
	case errors.Is(err, syscall.ENOSPC) && w.random.IntN(3) == 0:
		w.disk.SetSpace(-1)
	}
	return false, nil
}

// read compares one document with what the user wrote.
func (w *world) read(s *shelf.Shelf) error {
	id := documentID(w.random.IntN(documentCount))
	document, err := s.Read(id)
	wanted, exists := w.history.last()[id]
	if err == nil && exists && string(document.Data) == wanted || errors.Is(err, shelf.ErrNotFound) && !exists || errors.Is(err, shelf.ErrUnreadable) || isExpected(err) {
		return nil
	}
	return fmt.Errorf("Read of %s returned %.20q, %w, want %.20q", id, document.Data, err, wanted)
}

// limitSpace leaves only little space on the drive.
func (w *world) limitSpace(space int) {
	entries, err := w.disk.Entries(folder)
	if err != nil {
		return // The folder does not exist yet.
	}
	for _, entry := range entries {
		space += len(w.disk.Content(folder + "/" + entry.Name))
	}
	w.disk.SetSpace(int64(space))
}

// interrupt ends the program, and the power fails sometimes.
func (w *world) interrupt(isPowerFailure bool) {
	if isPowerFailure {
		w.disk.FailPower()
	} else {
		w.disk.Restart()
	}
}

// crashes counts what happened in all rounds of a simulation.
type crashes struct {
	replacements
	kills, powerFailures, interruptedOpens, fullDrives, closes atomic.Uint64
	// unconfirmedLost counts writes that were not on the drive when the power failed, unfinished those that counted although the
	// program was stopped before they returned. The others counted although they returned an error, because the flush after them
	// failed, or because they failed and could not be taken back.
	unconfirmedLost, unfinished, afterFailedFlush, failedAndKill, failedAndPowerFailure atomic.Uint64
}

func (c *crashes) String() string {
	return fmt.Sprintf("%d kills, %d power failures, %d interrupted opens on top, %d of them because of a full drive, %d times closed; "+
		"unconfirmed writes were lost %d times, unfinished ones counted %d times; "+
		"a write whose flush failed counted %d times; a failed write that could not be taken back counted %d times after a power "+
		"failure and %d times without one; %v",
		c.kills.Load(), c.powerFailures.Load(), c.interruptedOpens.Load(), c.fullDrives.Load(), c.closes.Load(),
		c.unconfirmedLost.Load(), c.unfinished.Load(), c.afterFailedFlush.Load(), c.failedAndPowerFailure.Load(), c.failedAndKill.Load(), &c.replacements)
}

// open opens the collection. Before that works, it can be interrupted several times.
func (w *world) open(count *crashes, isPowerFailure *bool) (opened *shelf.Shelf, err error) {
	err = w.openAll(count, isPowerFailure, func() (err error) {
		opened, err = w.start()
		return err
	})
	return opened, err
}

// openAll does the same for all collections of a program, which start opens.
func (w *world) openAll(count *crashes, isPowerFailure *bool, start func() error) error {
	// Sometimes, many attempts end early, one after the other. Then there are leftovers of several of them at the same time.
	attempts, isStopped := 5, func() bool { return w.random.IntN(3) == 0 }
	if w.random.IntN(8) == 0 {
		attempts, isStopped = 12, func() bool { return w.random.IntN(6) > 0 }
	}
	for attempt := 0; ; attempt++ {
		if attempt < attempts && isStopped() {
			w.disk.StopAfter(w.random.IntN(60))
		}
		if attempt < attempts && w.random.IntN(8) == 0 {
			w.limitSpace(w.random.IntN(20_000))
		}
		canBeAway := attempt < attempts && w.random.IntN(6) == 0
		if canBeAway {
			w.disk.SetAway(0.1)
		}
		if attempt < attempts && w.random.IntN(6) == 0 {
			w.disk.SetReadFailures(0.05)
		}
		err := start()
		w.disk.SetReadFailures(0)
		w.disk.SetSpace(-1)
		w.disk.SetAway(0)
		if attempt >= attempts {
			w.disk.SetFailures(0)
		}
		if err == nil {
			return nil
		}
		if !errors.Is(err, shelf.ErrUnavailable) || !isExpected(err) && !canBeAway {
			return fmt.Errorf("does not open: %w", err)
		}
		count.interruptedOpens.Add(1)
		if errors.Is(err, syscall.ENOSPC) {
			count.fullDrives.Add(1)
		}
		isPowerFailureNow := w.random.IntN(2) == 0
		*isPowerFailure = *isPowerFailure || isPowerFailureNow
		w.interrupt(isPowerFailureNow)
	}
}

// Crashes happen at random places, also during recovery, again and again on the same disk.
func TestCrashes(t *testing.T) {
	t.Parallel()
	var count crashes
	rounds := simulate(t, func(seed uint64) error {
		w, err := newWorld(seed, 1, &count.replacements)
		if err != nil {
			return err
		}
		isPowerFailure := false
		for range 8 {
			w.settings.FlushWrites = w.random.IntN(3) == 0
			w.disk.SetFailures([]float64{0, 0, 0.002, 0.02}[w.random.IntN(4)])
			s, err := w.open(&count, &isPowerFailure)
			if err != nil {
				return err
			}
			// Reading must work whatever the disk does to writes, and it must not end the program.
			w.disk.StopAfter(-1)
			if err := w.checkAfterCrash(&count, s, isPowerFailure); err != nil {
				return fmt.Errorf("power failure %t: %w", isPowerFailure, err)
			}
			w.disk.StopAfter(w.random.IntN(900))
			if w.random.IntN(6) == 0 {
				w.limitSpace(w.random.IntN(50_000))
			}
			if w.random.IntN(4) == 0 {
				w.disk.SetReadFailures(0.01)
			}
			if err := w.use(s, w.random.IntN(150)); err != nil {
				return err
			}
			if w.random.IntN(3) == 0 {
				if err := s.Close(); err == nil {
					count.closes.Add(1)
					w.history.confirmed = w.history.done
				} else if !isExpected(err) {
					return fmt.Errorf("Close returned %w", err)
				}
			}
			w.history.observe(s)
			if isPowerFailure = w.random.IntN(3) > 0; isPowerFailure {
				count.powerFailures.Add(1)
			} else {
				count.kills.Add(1)
			}
			w.interrupt(isPowerFailure)
			w.disk.SetReadFailures(0)
			w.disk.SetSpace(-1)
		}
		return nil
	})
	t.Logf("RESULT crashes: %d rounds, %v", rounds, &count)
	count.expectSome(t, rounds)
}

// add counts what a crash did to the last writes.
func (c *crashes) add(h *history, index int, isPowerFailure bool) {
	switch {
	case index < h.done:
		c.unconfirmedLost.Add(1)
	case index == h.done:
	case !h.hasReturned:
		c.unfinished.Add(1)
	case h.isWritten:
		c.afterFailedFlush.Add(1)
	case isPowerFailure:
		c.failedAndPowerFailure.Add(1)
	default:
		c.failedAndKill.Add(1)
	}
}

// checkFiles returns an error if there is any file that the collection does not need, or if one is missing except for the damaged ones.
func (w *world) checkFiles(s *shelf.Shelf, damaged ...string) error {
	entries, err := w.disk.Entries(folder)
	if err != nil {
		return err
	}
	needed := map[string]bool{}
	for _, number := range append(s.DataFiles(), s.ReplacedFiles()...) {
		needed[datafile.Name(number)] = true
	}
	journals := 0
	for _, entry := range entries {
		switch {
		case strings.HasSuffix(entry.Name, setAsideSuffix):
			// A damaged file gets this name before it leaves the list.
			delete(needed, strings.TrimSuffix(entry.Name, ".damaged"))
		case strings.HasSuffix(entry.Name, journal.Suffix):
			journals++
		case strings.HasSuffix(entry.Name, datafile.Suffix):
			if !needed[entry.Name] {
				return fmt.Errorf("%s is left over", entry.Name)
			}
			delete(needed, entry.Name)
		}
	}
	for _, path := range damaged {
		delete(needed, strings.TrimPrefix(path, folder+"/"))
	}
	if journals != 1 || len(needed) > 0 {
		return fmt.Errorf("there are %d journals, and these data files are missing: %v", journals, needed)
	}
	return nil
}

// checkAfterCrash expects the state after a write that is not older than the last one that must be there.
func (w *world) checkAfterCrash(count *crashes, s *shelf.Shelf, isPowerFailure bool) error {
	known, err := readAll(s)
	if err != nil {
		return err
	}
	if known.isDamaged {
		return fmt.Errorf("it is damaged, and %d documents are unreadable", len(known.unreadable))
	}
	index, err := w.history.reached(known)
	if err != nil {
		return err
	}
	if earliest := w.history.earliest(isPowerFailure); index < earliest {
		return fmt.Errorf("write %d is the last one, and write %d must be there", index, earliest)
	}
	count.add(&w.history, index, isPowerFailure)
	if err := w.checkFiles(s); err != nil {
		return err
	}
	if s.LastFlushed() != s.LastWrite() {
		return fmt.Errorf("after opening, write %d is the last one and %d the last flushed one", s.LastWrite(), s.LastFlushed())
	}
	w.history.goOnFrom(index)
	return nil
}
