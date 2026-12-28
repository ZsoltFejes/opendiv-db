package shelf_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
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
}

func newProgram(seed uint64, limit int) (*program, error) {
	p := &program{disk: simulated.New(rand.New(rand.NewPCG(seed, 4))), limit: limit}
	p.history.begin(map[string]string{})
	return p, errors.Join(p.disk.CreateFolder("db"), p.disk.FlushFolder(""))
}

func (p *program) open() (*shelf.Shelf, error) {
	p.disk.StopAfter(max(0, p.limit-p.disk.Operations()))
	return shelf.Open(p.disk, folder, shelf.Settings{Keys: encryption.Plain{}})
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

// run creates a collection, writes, closes it, is killed, and finds damage in a data file and in the journal.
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
		}
		return nil
	}
	write := func(document int, data string) func() error {
		return func() error { return p.write(s, document, data) }
	}
	flush := func() error { return s.Flush() }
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
		write(2, "4"), write(1, ""), flush, write(3, "5"),
		reopen,
		write(4, "6"), write(0, "7"), flush, write(5, "8"),
		func() error { return p.damage(".data") },
		func() error { _, err := readAll(s); return err },
		write(6, "9"), write(4, ""), flush, write(2, "10"),
		reopen,
		write(7, "11"), flush, write(0, "12"),
		func() error { return p.damage(".journal") },
		reopen,
		write(8, "13"), flush,
		func() error { return s.Close() },
	)
}

// damage changes a byte in the last file of a kind, near its beginning.
func (p *program) damage(ending string) error {
	entries, err := p.disk.Entries(folder)
	if err != nil {
		return err
	}
	p.isDamaged = true
	var path string
	for _, entry := range entries {
		if len(entry.Name) > len(ending) && entry.Name[len(entry.Name)-len(ending):] == ending {
			path = folder + "/" + entry.Name
		}
	}
	content := p.disk.Content(path)
	content[min(len(content)-1, 90)] ^= 1
	p.disk.SetContent(path, content)
	return nil
}

// check opens the collection after the program was stopped. That is stopped too, at another operation. It reports whether it was.
func (p *program) check(stopAt int, isPowerFailure bool) (isStopped bool, err error) {
	interrupt := func() {
		if isPowerFailure {
			p.disk.FailPower()
		} else {
			p.disk.Restart()
		}
	}
	interrupt()
	settings := shelf.Settings{Keys: encryption.Plain{}}
	p.disk.StopAfter(stopAt)
	if s, err := shelf.Open(p.disk, folder, settings); err == nil {
		p.disk.StopAfter(-1)
		return false, p.compare(s, isPowerFailure)
	} else if !errors.Is(err, simulated.ErrStopped) {
		return false, fmt.Errorf("does not open: %w", err)
	}
	interrupt()
	s, err := shelf.Open(p.disk, folder, settings)
	if err != nil {
		return false, fmt.Errorf("does not open after an interrupted recovery: %w", err)
	}
	return true, p.compare(s, isPowerFailure)
}

func (p *program) compare(s *shelf.Shelf, isPowerFailure bool) error {
	known, err := readAll(s)
	if err != nil {
		return err
	}
	index, err := p.history.reached(known)
	if err != nil {
		return err
	}
	if earliest := p.history.earliest(isPowerFailure); index < earliest {
		return fmt.Errorf("write %d is the last one, and write %d must be there", index, earliest)
	}
	if known.isDamaged && !p.isDamaged {
		return errors.New("documents are unreadable without damage")
	}
	return nil
}

// A program that creates, writes, damages and recovers a collection is stopped at each operation, and then its recovery at each of its
// operations.
func TestStopAtEveryOperation(t *testing.T) {
	t.Parallel()
	for _, isPowerFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("power failure %t", isPowerFailure), func(t *testing.T) {
			t.Parallel()
			stops := 0
			for limit, isComplete := 0, false; !isComplete; limit++ {
				for stopAt, isStopped := 0, true; isStopped; stopAt++ {
					p, err := newProgram(uint64(limit*1000+stopAt), limit+2) // The first two operations prepare the disk.
					check(t, err)
					err = p.run()
					if isComplete = err == nil; !isComplete && !errors.Is(err, simulated.ErrStopped) {
						t.Fatalf("stopped at operation %d, the program ended with %v", limit, err)
					}
					if isStopped, err = p.check(stopAt, isPowerFailure); err != nil {
						t.Fatalf("stopped at operation %d, and recovery at operation %d: %v", limit, stopAt, err)
					}
					stops++
				}
			}
			t.Logf("RESULT stops: %d", stops)
		})
	}
}
