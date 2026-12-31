package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
)

// People decide by the last line of the log, so nothing can follow it, whatever else goes wrong.
func (p *program) expectLastLine(texts ...string) {
	p.Helper()
	lines := strings.Split(strings.TrimSuffix(p.String(), "\n"), "\n")
	last := lines[len(lines)-1]
	for _, text := range texts {
		if !strings.Contains(last, text) {
			p.Errorf("the last line is %q, want one with %q", last, texts)
			return
		}
	}
}

// The folder of a collection disappears while both programs run, so neither can close its database in the right way.
func TestLastLineAfterFailedClose(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	database := main.connect(serving)
	main.write(database, "Fruits", "apple")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	remove := func(s *system) {
		t.Helper()
		if err := os.RemoveAll(filepath.Join(s.data(), "Fruits")); err != nil {
			t.Fatal(err)
		}
	}
	remove(main)
	remove(other)
	for name, last := range map[*program][]string{
		serving: {"backup has every change"},
		copying: {"msg=stopping", "terminated", "not_copied="},
	} {
		name.send(syscall.SIGTERM)
		name.expectEnd(1)
		name.waitFor("level=ERROR", "closing the database failed", "reason=")
		name.expectNone("opendivdb: ")
		name.expectNone(main.data())
		name.expectNone(other.data())
		name.expectLastLine(last...)
	}
}

func (s *system) makeFolder(collection string) {
	s.Helper()
	if err := os.MkdirAll(filepath.Join(s.data(), collection), 0o700); err != nil {
		s.Fatal(err)
	}
}

// followInMemory lets a backup run whose parts behave as a test wants, until it gets a signal.
func followInMemory(t *testing.T, run func(ctx context.Context) error, closeBackup closer, status replication.Status) (log *output, took time.Duration, err error) {
	t.Helper()
	log = &output{news: make(chan struct{})}
	backup := following{
		run:      run,
		status:   func() replication.Status { return status },
		database: databaseFolder{Closer: closeBackup, path: "/secret/path"},
		log:      slog.New(slog.NewTextHandler(log, nil)),
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- backup.follow(ctx) }()
	time.Sleep(time.Minute)
	started := time.Now()
	sendSignal(cancel)
	err = <-ended
	return log, time.Since(started), err
}

func TestTimeForStoppingBackup(t *testing.T) {
	compared := replication.Status{UpToDate: time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC), NotCopiedCount: 0}
	runs := func(longer time.Duration) func(ctx context.Context) error {
		return func(ctx context.Context) error { <-ctx.Done(); time.Sleep(longer); return nil }
	}
	closes := func(needed time.Duration) closer { return func() error { time.Sleep(needed); return nil } }
	for name, test := range map[string]struct {
		run         func(ctx context.Context) error
		closeBackup closer
		took        time.Duration
		isLate      bool
		last        string
	}{
		"in time":                              {runs(5 * time.Second), closes(3 * time.Second), 8 * time.Second, false, "not_copied=0"},
		"slow copying, and closing that hangs": {runs(5 * time.Second), closes(time.Hour), stoppingTime, true, "not_copied=0"},
		"copying that hangs":                   {runs(time.Hour), closes(0), stoppingTime, true, "not_copied=unknown"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer time.Sleep(2 * time.Hour) // The bubble must not end before everything that hangs.
				log, took, err := followInMemory(t, test.run, test.closeBackup, compared)
				if took != test.took || err != nil {
					t.Errorf("stopping took %v and returned %v, want %v", took, err, test.took)
				}
				if late := log.lines("closing the database takes too long"); (len(late) == 1) != test.isLate {
					t.Errorf("the log says %q", late)
				}
				lines := log.lines()
				if last := lines[len(lines)-1]; !strings.Contains(last, "msg=stopping") || !strings.Contains(last, test.last) {
					t.Errorf("the last line is %q, want one with %q", last, test.last)
				}
			})
		})
	}
}

// Not every error of the storage has its path in the way in which those of the operating system have it.
func TestReasonsShowNoPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log, _, err := followInMemory(t, func(ctx context.Context) error { <-ctx.Done(); return nil }, func() error {
			return fmt.Errorf("closing collection: %s was replaced", "/secret/path/Fruits/0000000001.data")
		}, replication.Status{})
		checkNotShown(t, err, "/secret/path")
		if len(log.lines("/secret/path")) > 0 || len(log.lines("database.path/Fruits/0000000001.data was replaced")) != 1 {
			t.Errorf("the log is:\n%s", log)
		}
	})
}

// Otherwise, only clients that ask for the collection would find out.
func TestUnusableCollectionsAreNamedAtTheStart(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	main.writeDirectly("Fruits", "apple")
	serving := main.serve()
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	serving.expectNone("cannot be used")
	copying.expectNone("cannot be used")
	copying.stop()
	serving.stop()
	for _, s := range []*system{main, other} {
		if err := os.Symlink(filepath.Join(s.folder, "nowhere"), filepath.Join(s.data(), "Lost")); err != nil {
			t.Fatal(err)
		}
		s.makeFolder("Old")
		writeFile(t, "{}", s.data(), "Old", "apple")
		for _, name := range []string{"Lost", "Old"} {
			testdamage.List(t, disk.System{}, s.data(), name, testdamage.Begun)
		}
	}
	for started, ready := range map[*program]string{main.start("serve"): "can connect", other.start("backup"): "nothing can be copied at the moment"} {
		started.waitFor(ready)
		started.waitFor("level=WARN", "cannot be used", "collection=Lost", "no such file")
		started.waitFor("level=WARN", "cannot be used", "collection=Old", "none of version 4")
		log := started.String()
		if strings.LastIndex(log, "cannot be used") > strings.Index(log, ready) {
			t.Errorf("the collections are named after the line with %q", ready)
		}
		started.expectNone("cannot be used", "collection=Fruits")
		started.expectNone("cannot be used", main.folder)
		started.expectNone("cannot be used", other.folder)
	}
}

// A folder that somebody copied into the database looks like a collection, but nobody can use it.
func TestUnlistedIsAWarning(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	main.writeDirectly("Fruits", "apple")
	main.makeFolder("Empty")
	writeFile(t, "{}", main.data(), "Fruits of 2025", "apple")
	serving := main.serve()
	const warning = `level=WARN msg="a folder is not in the list of the collections, so it is not used" folder=`
	serving.waitFor(warning + "Empty")
	serving.waitFor(warning + `"Fruits of 2025"`)
	if log := serving.String(); strings.Count(log, "it is not used") != 2 || strings.Contains(log, "cannot be used") {
		t.Errorf("serve does not name each folder once:\n%s", log)
	}
	serving.expectNone("it is not used", main.folder)
}

// Both programs name what is missing on their own side, and the backup also what is missing on the main copy.
func TestMissingCollectionsAreErrors(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	for _, name := range []string{"Damaged", "Lost here", "Lost there"} {
		main.writeDirectly(name, "apple")
	}
	serving := main.serve()
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time", "not_copied=0")
	serving.stop()
	copying.stop()
	if err := errors.Join(os.RemoveAll(filepath.Join(main.data(), "Lost here")), os.RemoveAll(filepath.Join(other.data(), "Lost there"))); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*system{main, other} {
		journals, err := filepath.Glob(filepath.Join(s.data(), "Damaged", "*.journal"))
		if err != nil || len(journals) == 0 {
			t.Fatalf("the journals are %q, %v", journals, err)
		}
		for _, journal := range journals {
			writeFile(t, "damaged", journal)
		}
	}
	serving = main.serve()
	serving.waitFor("level=ERROR", "a collection cannot be used", `collection="Lost here"`, "the collection is missing", "Bring its folder back")
	serving.waitFor("level=WARN", "a collection cannot be used", "collection=Damaged")
	other.file = writeFile(t, mainSettings+fmt.Sprintf("  main: %q\n", serving.address("backups can connect")), other.folder, "again.yml")
	copying = other.start("backup")
	copying.waitFor("level=ERROR", "a collection cannot be used", `collection="Lost there"`, "the collection is missing", "Bring its folder back")
	copying.waitFor("level=WARN", "a collection cannot be used", "collection=Damaged")
	copying.waitFor("level=ERROR", "not copied", `collection="Lost here"`, "missing on the main copy")
	copying.waitFor("level=ERROR", "not copied", `collection="Lost there"`, "in the backup")
	copying.waitFor("level=WARN", "not copied", "collection=Damaged")
	copying.stop()
	for _, started := range []*program{serving, copying} {
		if found := started.lines("level=ERROR"); slices.ContainsFunc(found, func(line string) bool { return !strings.Contains(line, `collection="Lost `) }) {
			t.Errorf("there are other errors in the log: %q", found)
		}
	}
}
