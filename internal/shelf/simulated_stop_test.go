package shelf_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// program does the same each time, up to an operation at which it is stopped.
type program struct {
	disk *simulated.Disk
	// limit is the operation at which it is stopped.
	limit   int
	history history
	// isDamaged is true as soon as something was damaged. Documents can be unreadable from then on, but not wrong.
	isDamaged bool
	work      *replacements
	// journal is the number of the current journal, or 0 if the collection was just opened.
	journal uint64
	// openFiles is the limit of the budget. If it is small, files are closed and opened all the time.
	openFiles int
}

func newProgram(seed uint64, limit int) (*program, error) {
	p := &program{disk: simulated.New(rand.New(rand.NewPCG(seed, 4))), limit: limit, work: &replacements{}}
	p.history.begin(map[string]string{})
	return p, errors.Join(p.disk.CreateFolder("db"), p.disk.FlushFolder(""))
}

func (p *program) open() (*shelf.Shelf, error) {
	p.disk.StopAfter(max(0, p.limit-p.disk.Operations()))
	p.journal = 0
	limits := shelf.Limits{Documents: 3, Bytes: 1 << 20, OldBytes: 60, Journal: 400}
	return shelf.Open(p.disk, folder, shelf.Settings{Keys: encryption.Plain{}, Limits: limits, Budget: shelf.NewBudget(int64(p.openFiles), p.openFiles)})
}

func (p *program) write(s *shelf.Shelf, document int, data string) error {
	id := documentID(document)
	after := map[string]string{}
	for other, value := range p.history.last() {
		after[other] = value
	}
	var err error
	if after[id] = data; data == "" {
		delete(after, id)
		err = s.Delete(id)
	} else {
		_, err = s.Write(id, []byte(data))
	}
	number := s.LastWrite()
	if err != nil {
		number++
	}
	p.history.states, p.history.numbers = append(p.history.states, after), append(p.history.numbers, number)
	if err == nil {
		p.history.done = len(p.history.states) - 1
	}
	return err
}

// run creates a collection, writes, splits and cleans files, closes it, is killed, and finds damage in a data file and in the journal.
func (p *program) run() error {
	s, err := p.open()
	if err != nil {
		return err
	}
	defer func() { p.history.observe(s) }()
	do := func(steps ...func() error) error {
		for _, step := range steps {
			if err := step(); err != nil {
				return err
			}
			p.history.observe(s)
			p.work.countJournal(s, &p.journal)
		}
		return nil
	}
	write := func(document int, data string) func() error {
		return func() error { return p.write(s, document, data) }
	}
	flush := func() error { return s.Flush() }
	maintain := func() error { return p.work.maintain(s) }
	reopen := func() (err error) {
		p.disk.Restart()
		s, err = p.open()
		if err != nil {
			// The history was observed before, and there is nothing new to see.
			s = &shelf.Shelf{}
		}
		return err
	}
	return do(
		write(0, "1"), flush, write(1, "2"), write(0, "3"),
		func() error { return s.Close() }, reopen,
		write(2, "4"), write(1, ""), flush, write(3, "5"), maintain,
		reopen,
		write(4, "6"), write(0, "7"), flush, write(5, "8"), maintain, maintain,
		write(0, "7.1"), write(0, "7.2"), write(0, "7.3"), write(0, "7.4"), maintain,
		func() error { return p.damage(".data") },
		func() error { _, err := readAll(s); return err },
		write(6, "9"), write(4, ""), flush, write(2, "10"),
		reopen,
		write(7, "11"), flush, write(0, "12"),
		func() error { return p.damage(".journal") },
		reopen,
		write(8, "13"), flush,
		func() error { return s.Close() },
		func() error { return p.loseDataFile() },
		reopen,
		write(9, "14"), flush,
	)
}

// loseDataFile removes the last data file. Then only the journal has its documents.
func (p *program) loseDataFile() error {
	p.isDamaged = true
	path, err := p.lastFile(".data")
	if err == nil {
		p.disk.SetContent(path, nil)
	}
	return err
}

// damage changes a byte in the last file of a kind, near its beginning.
func (p *program) damage(ending string) error {
	path, err := p.lastFile(ending)
	if err != nil {
		return err
	}
	p.isDamaged = true
	content := p.disk.Content(path)
	content[min(len(content)-1, 90)] ^= 1
	p.disk.SetContent(path, content)
	return nil
}

func (p *program) lastFile(ending string) (path string, err error) {
	entries, err := p.disk.Entries(folder)
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name, ending) {
			path = folder + "/" + entry.Name
		}
	}
	return path, err
}

// onOwnDisk returns the program with a copy of the disk, so that it can end in several ways.
func (p *program) onOwnDisk(seed uint64) *program {
	other := *p
	other.disk = p.disk.Clone(rand.New(rand.NewPCG(seed, 6)))
	return &other
}

func (p *program) interrupt(isPowerFailure bool) {
	if isPowerFailure {
		p.disk.FailPower()
	} else {
		p.disk.Restart()
	}
}

// uninterrupted returns what is found on a copy of the disk if nothing stops recovery.
func (p *program) uninterrupted(isPowerFailure bool) (found, error) {
	s, err := shelf.Open(p.disk.Clone(rand.New(rand.NewPCG(1, 5))), folder, shelf.Settings{Keys: encryption.Plain{}})
	if err != nil {
		return found{}, fmt.Errorf("does not open: %w", err)
	}
	return p.compare(s, isPowerFailure)
}

// check opens the collection after the program was stopped. That is stopped too, at another operation. It reports whether it was. The
// reference is what must be found, or nil if that depends on what a power failure takes now.
func (p *program) check(stopAt int, reference *found) (isStopped bool, err error) {
	isPowerFailure := reference == nil
	p.interrupt(isPowerFailure)
	if reference == nil {
		known, err := p.uninterrupted(isPowerFailure)
		if err != nil {
			return false, err
		}
		reference = &known
	}
	settings := shelf.Settings{Keys: encryption.Plain{}}
	p.disk.StopAfter(stopAt)
	if _, err := shelf.Open(p.disk, folder, settings); err == nil {
		return false, nil
	} else if !errors.Is(err, simulated.ErrStopped) {
		return false, fmt.Errorf("does not open: %w", err)
	}
	p.interrupt(isPowerFailure)
	s, err := shelf.Open(p.disk, folder, settings)
	if err != nil {
		return false, fmt.Errorf("does not open after an interrupted recovery: %w", err)
	}
	known, err := p.compare(s, isPowerFailure)
	if err != nil {
		return false, fmt.Errorf("after an interrupted recovery: %w", err)
	}
	if err := known.expectSame(*reference); err != nil {
		return false, fmt.Errorf("after an interrupted recovery: %w", err)
	}
	return true, nil
}

func (p *program) compare(s *shelf.Shelf, isPowerFailure bool) (found, error) {
	known, err := readAll(s)
	if err != nil {
		return found{}, err
	}
	index, err := p.history.reached(known)
	if err != nil {
		return found{}, err
	}
	if earliest := p.history.earliest(isPowerFailure); index < earliest {
		return found{}, fmt.Errorf("write %d is the last one, and write %d must be there", index, earliest)
	}
	if known.isDamaged && !p.isDamaged {
		return found{}, errors.New("documents are unreadable without damage")
	}
	return known, nil
}

// A program that creates, writes, damages and recovers a collection is stopped at each operation, and then its recovery at each of its
// operations.
func TestStopAtEveryOperation(t *testing.T) {
	t.Parallel()
	const shares = 4 // They run side by side.
	for _, isPowerFailure := range []bool{false, true} {
		for share := range shares {
			t.Run(fmt.Sprintf("power failure %t, share %d", isPowerFailure, share), func(t *testing.T) {
				t.Parallel()
				stops, work := 0, &replacements{}
				for limit, isComplete := share, false; !isComplete; limit += shares {
					p, err := newProgram(uint64(limit), limit+2) // The first two operations prepare the disk.
					check(t, err)
					p.openFiles = share % 2 // 0 stands for the default.
					err = p.run()
					work = p.work
					if isComplete = err == nil; !isComplete && !errors.Is(err, simulated.ErrStopped) {
						t.Fatalf("stopped at operation %d, the program ended with %v", limit, err)
					}
					var reference *found
					if !isPowerFailure {
						p.interrupt(false)
						known, err := p.uninterrupted(false)
						if err != nil {
							t.Fatalf("stopped at operation %d: %v", limit, err)
						}
						reference = &known
					}
					for stopAt, isStopped := 0, true; isStopped; stopAt++ {
						// Each time, the power failure takes something else.
						if isStopped, err = p.onOwnDisk(uint64(limit*1000+stopAt)).check(stopAt, reference); err != nil {
							t.Fatalf("stopped at operation %d, and recovery at operation %d: %v", limit, stopAt, err)
						}
						stops++
					}
				}
				t.Logf("RESULT stops: %d; in the last program, %v", stops, work)
				if work.splits.Load() == 0 || work.cleanings.Load() == 0 || work.journals.Load() < 4 { // 2 are from closing.
					t.Error("no file was split, or none was cleaned, or there were too few new journals")
				}
			})
		}
	}
}
