package shelf_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// The tests in this file interrupt recovery at each of its operations, once or twice in a row, by kills and by power failures.

// interruptions calls visit for each way to interrupt the first opening of the collection that prepare returns, and also the next one
// if isTwice is true. It does everything with a power failure several times, because each one takes something else.
func interruptions(t *testing.T, rounds int, isTwice bool, prepare func() *simulated.Disk, visit func(t *testing.T, d *simulated.Disk, isPowerFailure bool)) {
	t.Helper()
	interrupt := func(d *simulated.Disk, isPowerFailure bool) {
		if isPowerFailure {
			d.FailPower()
		} else {
			d.Restart()
		}
	}
	for _, first := range []bool{false, true} {
		t.Run(fmt.Sprintf("power failure %t", first), func(t *testing.T) {
			t.Parallel()
			prepared, seed := prepare(), uint64(0)
			next := func() *simulated.Disk {
				seed++
				return prepared.Clone(rand.New(rand.NewPCG(seed, 7)))
			}
			// openAt reports whether recovery had fewer operations.
			openAt := func(d *simulated.Disk, operation int, isPowerFailure bool) (isComplete bool) {
				d.StopAfter(operation)
				_, err := shelf.Open(d, folder, plain())
				if err != nil && !errors.Is(err, simulated.ErrStopped) {
					t.Fatalf("interrupted at operation %d, Open returned %v", operation, err)
				}
				interrupt(d, isPowerFailure)
				return err == nil
			}
			for round := range rounds {
				if round > 0 && !first && !isTwice {
					break
				}
				for operation, isComplete := 0, false; !isComplete; operation++ {
					d := next()
					isComplete = openAt(d, operation, first)
					t.Logf("interrupted at operation %d", operation)
					visit(t, d, first)
					if !isTwice {
						continue
					}
					for _, second := range []bool{false, true} {
						if round > 0 && !first && !second {
							continue
						}
						for again, isAgainComplete := 0, false; !isAgainComplete; again++ {
							d := next()
							openAt(d, operation, first)
							isAgainComplete = openAt(d, again, second)
							visit(t, d, first || second)
						}
					}
				}
			}
		})
	}
}

// Only the journal has the documents of a missing data file, until another one follows it.
func TestInterruptedRecoveryLosesNothing(t *testing.T) {
	t.Parallel()
	interruptions(t, 1, true, func() *simulated.Disk {
		d := newDisk(t)
		s := open(t, d, flushing())
		write(t, s, "apple", "1")
		check(t, s.CloseWithJournal())
		d.SetContent(files(t, d, ".data")[0], nil)
		return d
	}, func(t *testing.T, d *simulated.Disk, _ bool) {
		expectStates(t, open(t, d, plain()), map[string]string{"apple": "1", "other": "unreadable"})
	})
}

// The journal of an interrupted recovery is damaged. It must be known that something is missing, because the data file can have an
// older version.
func TestDamageAfterInterruptedRecovery(t *testing.T) {
	t.Parallel()
	original := folder + "/" + journal.Name(2)
	interruptions(t, 10, false, func() *simulated.Disk {
		d := newDisk(t)
		s := open(t, d, flushing())
		write(t, s, "apple", "1")
		write(t, s, "apple", "2")
		if first := files(t, d, ".journal")[0]; first != original {
			t.Errorf("the first journal is %s, want %s", first, original)
		}
		d.Restart()
		return d
	}, func(t *testing.T, d *simulated.Disk, isPowerFailure bool) {
		journals := files(t, d, ".journal")
		if len(journals) != 1 || isPowerFailure && journals[0] == original {
			return // Without a recovery, a power failure and damage together can take the last writes.
		}
		before := allFiles(t, d)
		content := before[journals[0]]
		var previous journalSeen
		expectNotOld := func(what string, damaged string) {
			t.Helper()
			seen := seeJournal(t, d, plain().Keys, journals[0], damaged)
			if reflect.DeepEqual(seen, previous) {
				return // Open cannot tell it from the one before.
			}
			previous = seen
			restoreFiles(t, d, before)
			d.SetContent(journals[0], []byte(damaged))
			s, err := shelf.Open(d, folder, plain())
			if err != nil {
				if !errors.Is(err, shelf.ErrUnavailable) {
					t.Errorf("%s, Open returned %v", what, err)
				}
				return
			}
			if got := state(t, s, "apple"); got != "2" && got != "unreadable" {
				t.Errorf("%s, the document is %s, want 2", what, got)
			}
			d.Restart()
		}
		for place := 0; place < len(content); place += 13 {
			changed := []byte(content)
			changed[place] ^= 1
			expectNotOld(fmt.Sprintf("with byte %d of %d changed", place, len(content)), string(changed))
		}
		first := 0
		if isPowerFailure {
			// The end of the data file can be lost too, and then only the start of the journal says what a cut journal had.
			first = recordEnds([]byte(content))[2] // There are two places for each record.
		}
		for place := first; place < len(content); place += 13 {
			expectNotOld(fmt.Sprintf("cut at %d of %d", place, len(content)), content[:place])
		}
		for _, place := range recordEnds([]byte(content)) {
			if place >= first {
				expectNotOld(fmt.Sprintf("cut behind a record at %d of %d", place, len(content)), content[:place])
			}
		}
		changed := []byte(content)
		changed[len(changed)-1] ^= 1
		expectNotOld("with the last byte changed", string(changed))
	})
}

// Nobody noticed the damage of the data file before the program was killed. Recovery does not notice it either, so it must keep the
// copies in the journal.
func TestUnnoticedDamageSurvivesRecovery(t *testing.T) {
	t.Parallel()
	interruptions(t, 1, true, func() *simulated.Disk {
		d := damaged(t)
		s := open(t, d, plain())
		write(t, s, "after", "1")
		check(t, s.Flush())
		d.Restart()
		return d
	}, func(t *testing.T, d *simulated.Disk, _ bool) {
		for range 2 {
			expectStates(t, open(t, d, plain()), map[string]string{"after": "1", "new": "1", "old": "unreadable"})
			d.Restart()
		}
	})
}

// Recovery finds writes that are not on the drive. If the power fails while it copies them, they can be gone, and that is no damage.
func TestUnflushedWritesAreNoDamage(t *testing.T) {
	t.Parallel()
	interruptions(t, 5, true, func() *simulated.Disk {
		d := newDisk(t)
		s := open(t, d, plain())
		write(t, s, "apple", "1")
		check(t, s.Flush())
		write(t, s, "apple", "2")
		write(t, s, "pear", "1")
		d.Restart()
		return d
	}, func(t *testing.T, d *simulated.Disk, _ bool) {
		for range 2 {
			s := open(t, d, plain())
			apple, pear := state(t, s, "apple"), state(t, s, "pear")
			if apple != "1" && apple != "2" || pear != "1" && pear != "missing" || pear == "1" && apple != "2" {
				t.Fatalf("apple is %s and pear is %s", apple, pear)
			}
			// This write says what was flushed before.
			write(t, s, "plum", "1")
			d.FailPower()
		}
	})
}

// The power failure took a write, but the data file still has the one behind it. That must not count, and no record of recovery may
// close the gap as long as it is there.
func TestOldWriteStaysAwayDuringRecovery(t *testing.T) {
	t.Parallel()
	for name, isInJournal := range map[string]bool{"in the data file": false, "in the journal": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			interruptions(t, 1, true, func() *simulated.Disk {
				d := newDisk(t)
				s := open(t, d, plain())
				write(t, s, "apple", "1")
				check(t, s.Flush())
				paths := []string{files(t, d, ".journal")[0], files(t, d, ".data")[0]}
				var before, lost [2]int
				for index, path := range paths {
					before[index] = len(d.Content(path))
				}
				write(t, s, "apple", "lost")
				for index, path := range paths {
					lost[index] = len(d.Content(path))
				}
				write(t, s, "pear", "behind")
				d.Restart()
				for index, path := range paths {
					content := d.Content(path)
					if isInJournal == (index == 0) {
						clear(content[before[index]:lost[index]])
					} else {
						content = content[:before[index]]
					}
					d.SetContent(path, content)
				}
				return d
			}, func(t *testing.T, d *simulated.Disk, _ bool) {
				s := open(t, d, plain())
				expect(t, s, map[string]string{"apple": "1"})
				write(t, s, "plum", "1")
				d.Restart()
				expect(t, open(t, d, plain()), map[string]string{"apple": "1", "plum": "1"})
			})
		})
	}
}

// While recovery is interrupted, the last writes are in the journal and in the data file at each moment, so one changed byte takes nothing
// away.
func TestInterruptedRecoveryKeepsTwoCopies(t *testing.T) {
	t.Parallel()
	interruptions(t, 1, false, func() *simulated.Disk {
		d := newDisk(t)
		write(t, open(t, d, plain()), "apple", "1")
		d.Restart()
		return d
	}, func(t *testing.T, d *simulated.Disk, isPowerFailure bool) {
		if isPowerFailure {
			return // It can take away the end of the data file.
		}
		before := allFiles(t, d)
		for _, path := range files(t, d, ".journal") {
			content := before[path]
			for place := 0; place < len(content); place += 13 {
				restoreFiles(t, d, before)
				changed := []byte(content)
				changed[place] ^= 1
				d.SetContent(path, changed)
				if got := state(t, open(t, d, plain()), "apple"); got != "1" {
					t.Fatalf("with byte %d of %s changed, the document is %s, want 1", place, path, got)
				}
				d.Restart()
			}
		}
	})
}
