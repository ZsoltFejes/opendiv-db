package shelf_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// benchmarkID returns IDs as long as the usual ones, in an order that has nothing to do with the hashes.
func benchmarkID(number int) string { return fmt.Sprintf("0b2f1c2e-1111-4222-8333-%012d", number) }

// maintainedShelf is a collection on a real drive, with a goroutine that calls Maintain.
type maintainedShelf struct {
	*shelf.Shelf
	folder   string
	settings shelf.Settings
	work     chan struct{} // is never closed, because Maintain itself can announce more work.
	stop     chan struct{}
	worker   sync.WaitGroup
}

func newMaintained(b *testing.B, settings shelf.Settings) *maintainedShelf {
	b.Helper()
	m := &maintainedShelf{folder: filepath.Join(b.TempDir(), "Orders"), settings: settings}
	m.open(b)
	b.Cleanup(func() { m.close(b) })
	return m
}

func (m *maintainedShelf) open(b *testing.B) {
	b.Helper()
	m.work, m.stop = make(chan struct{}, 1), make(chan struct{})
	m.settings.NeedsWork = func() {
		select {
		case m.work <- struct{}{}:
		default:
		}
	}
	var err error
	m.Shelf, err = shelf.Open(disk.System{}, m.folder, m.settings)
	check(b, err)
	m.worker.Go(func() {
		for {
			select {
			case <-m.stop:
				return
			case <-m.work:
				if err := m.Maintain(); err != nil {
					b.Error(err)
				}
			}
		}
	})
}

func (m *maintainedShelf) stopWorker() {
	close(m.stop)
	m.worker.Wait()
}

func (m *maintainedShelf) close(b *testing.B) {
	b.Helper()
	m.stopWorker()
	check(b, m.Close())
}

func (m *maintainedShelf) fill(b *testing.B, count, size int) {
	b.Helper()
	body := bytes.Repeat([]byte("x"), size)
	for number := range count {
		if _, err := m.Write(benchmarkID(number), body); err != nil {
			b.Fatal(err)
		}
	}
}

// longest keeps the longest time of a call, and the time of all calls that took so long that they waited for something.
type longest struct{ nanoseconds, waited atomic.Int64 }

func (l *longest) measure(do func() error) error {
	start := time.Now()
	err := do()
	taken := int64(time.Since(start))
	if taken > int64(time.Millisecond) {
		l.waited.Add(taken)
	}
	for {
		known := l.nanoseconds.Load()
		if taken <= known || l.nanoseconds.CompareAndSwap(known, taken) {
			return err
		}
	}
}

func (l *longest) report(b *testing.B) {
	b.ReportMetric(float64(l.nanoseconds.Load())/1e6, "ms-longest")
}

// reportWaiting is for a single writer.
func (l *longest) reportWaiting(b *testing.B) {
	b.ReportMetric(float64(l.waited.Load())/float64(b.N), "ns-waiting/op")
}

func BenchmarkWrite(b *testing.B) {
	body := bytes.Repeat([]byte("x"), 1000)
	b.Run("new documents", func(b *testing.B) {
		m := newMaintained(b, plain())
		var most longest
		for number := 0; b.Loop(); number++ {
			check(b, most.measure(func() error { _, err := m.Write(benchmarkID(number), body); return err }))
		}
		most.report(b)
		most.reportWaiting(b)
	})
	b.Run("changing 1000 documents", func(b *testing.B) {
		m := newMaintained(b, plain())
		var most longest
		for number := 0; b.Loop(); number++ {
			check(b, most.measure(func() error { _, err := m.Write(benchmarkID(number%1000), body); return err }))
		}
		most.report(b)
		most.reportWaiting(b)
	})
	b.Run("flushed by 1", func(b *testing.B) {
		m := newMaintained(b, flushing())
		var most longest
		for number := 0; b.Loop(); number++ {
			check(b, most.measure(func() error { _, err := m.Write(benchmarkID(number), body); return err }))
		}
		most.report(b)
	})
	b.Run("flushed by 128", func(b *testing.B) {
		m := newMaintained(b, flushing())
		b.SetParallelism((127 + runtime.GOMAXPROCS(0)) / runtime.GOMAXPROCS(0))
		var number atomic.Int64
		var most longest
		b.RunParallel(func(all *testing.PB) {
			for all.Next() {
				id := benchmarkID(int(number.Add(1)))
				if err := most.measure(func() error { _, err := m.Write(id, body); return err }); err != nil {
					b.Error(err)
				}
			}
		})
		most.report(b)
	})
}

func BenchmarkScan(b *testing.B) {
	m := newMaintained(b, plain())
	m.fill(b, 10_000, 1000)
	for b.Loop() {
		found := 0
		check(b, m.Scan(func() error { return nil }, func(shelf.Document) error { found++; return nil }))
		if found != 10_000 {
			b.Fatalf("found %d documents", found)
		}
	}
}

// BenchmarkLargeCollection has all data files open that the default allows, and then only a few of them. It needs about 3 GB on the drive.
func BenchmarkLargeCollection(b *testing.B) {
	const count = 1_000_000
	m := newMaintained(b, plain())
	m.fill(b, count, 1000)
	m.close(b)
	b.Run("open after closing", func(b *testing.B) {
		for b.Loop() {
			m.open(b)
			b.StopTimer()
			m.close(b)
			b.StartTimer()
		}
	})
	m.open(b)
	random := rand.New(rand.NewPCG(1, 1))
	body := bytes.Repeat([]byte("y"), 1000)
	for name, budget := range map[string]*shelf.Budget{"by default": shelf.NewBudget(0, 0), "with 64 open files": shelf.NewBudget(0, 64)} {
		m.close(b)
		m.settings.Budget = budget
		m.open(b)
		b.Run("read "+name, func(b *testing.B) {
			for b.Loop() {
				_, err := m.Read(benchmarkID(random.IntN(count)))
				check(b, err)
			}
			b.ReportMetric(float64(len(m.Parts())), "files")
		})
		b.Run("write "+name, func(b *testing.B) {
			var most longest
			for b.Loop() {
				check(b, most.measure(func() error { _, err := m.Write(benchmarkID(random.IntN(count)), body); return err }))
			}
			most.report(b)
			most.reportWaiting(b)
		})
	}
}

// BenchmarkOpenAfterCrash needs about 1 GB on the drive. Opening the collection repairs it, so each time gets a new copy of what the crash
// left. The copy is on the drive already, as after a power failure.
func BenchmarkOpenAfterCrash(b *testing.B) {
	m := newMaintained(b, plain())
	m.fill(b, 300_000, 1000)
	m.close(b)
	m.open(b)
	body := bytes.Repeat([]byte("y"), 1000)
	for number := 0; m.JournalSize() < 60<<20; number++ {
		_, err := m.Write(benchmarkID(number*7%300_000), body)
		check(b, err)
	}
	size := float64(m.JournalSize()) / (1 << 20)
	crash := func() {
		m.stopWorker()
		check(b, m.Kill())
	}
	crash()
	left := m.folder
	for number := 0; b.Loop(); number++ {
		b.StopTimer()
		m.folder = fmt.Sprint(left, number)
		copyFolder(b, left, m.folder)
		b.StartTimer()
		m.open(b)
		b.StopTimer()
		crash()
		check(b, os.RemoveAll(m.folder))
		b.StartTimer()
	}
	b.ReportMetric(size, "MB")
	m.folder = left
	m.open(b)
}

func copyFolder(b *testing.B, from, to string) {
	b.Helper()
	check(b, os.CopyFS(to, os.DirFS(from)))
	entries, err := os.ReadDir(to)
	check(b, err)
	for _, entry := range entries {
		file, err := os.OpenFile(filepath.Join(to, entry.Name()), os.O_RDWR, 0)
		check(b, err)
		check(b, file.Sync())
		check(b, file.Close())
	}
}

// BenchmarkMaintain measures one split, one cleaning and one new journal, and how long a writer has to wait at most meanwhile.
func BenchmarkMaintain(b *testing.B) {
	run := func(b *testing.B, prepare func(s *shelf.Shelf), isDone func(s *shelf.Shelf) bool) {
		for b.Loop() {
			b.StopTimer()
			s, err := shelf.Open(disk.System{}, filepath.Join(b.TempDir(), "Orders"), plain())
			check(b, err)
			prepare(s)
			var most longest
			stop, writer := make(chan struct{}), sync.WaitGroup{}
			writer.Go(func() {
				for number := 0; ; number++ {
					select {
					case <-stop:
						return
					default:
						if err := most.measure(func() error { _, err := s.Write("writer", []byte("x")); return err }); err != nil {
							b.Error(err)
						}
						time.Sleep(20 * time.Microsecond)
					}
				}
			})
			b.StartTimer()
			check(b, s.Maintain())
			b.StopTimer()
			close(stop)
			writer.Wait()
			most.report(b)
			if !isDone(s) {
				b.Fatal("Maintain did something else")
			}
			check(b, s.Close())
			b.StartTimer()
		}
	}
	write := func(s *shelf.Shelf, count, size, different int) {
		body := bytes.Repeat([]byte("x"), size)
		for number := range count {
			_, err := s.Write(benchmarkID(number%different), body)
			check(b, err)
		}
	}
	b.Run("split", func(b *testing.B) {
		run(b, func(s *shelf.Shelf) { write(s, 4300, 1000, 4300) }, func(s *shelf.Shelf) bool { return len(s.Parts()) == 2 })
	})
	b.Run("cleaning", func(b *testing.B) {
		run(b, func(s *shelf.Shelf) { write(s, 4900, 1000, 500) }, func(s *shelf.Shelf) bool { return len(s.ReplacedFiles()) == 1 && len(s.Parts()) == 1 })
	})
	// A journal that is due lets writers go on while there is a new one. They wait for all of it if the journal is full.
	for name, isReady := range map[string]func(s *shelf.Shelf) bool{
		"new journal":           func(s *shelf.Shelf) bool { return s.JournalSize() > s.CurrentJournalLimit()+100_000 },
		"new journal when full": (*shelf.Shelf).IsJournalFull,
	} {
		b.Run(name, func(b *testing.B) {
			var number uint64
			run(b, func(s *shelf.Shelf) {
				write(s, 16_000, 1000, 16_000)
				for range 4 {
					check(b, s.Maintain())
				}
				for !isReady(s) {
					write(s, 1, 1000, 1)
				}
				number = s.JournalNumber()
			}, func(s *shelf.Shelf) bool { return s.JournalNumber() != number })
		})
	}
}
