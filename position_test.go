package opendivdb_test

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
)

func advance(t testing.TB, source *opendivdb.Source) opendivdb.Position {
	t.Helper()
	position, err := source.Advance()
	if err != nil {
		t.Fatalf("Advance: %v", err)
	}
	return position
}

func expectReached(t testing.TB, source *opendivdb.Source, position opendivdb.Position, want bool) {
	t.Helper()
	if got := source.Reached(position); got != want {
		t.Errorf("Reached(%v) returned %t, want %t", position, got, want)
	}
}

func TestAdvance(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	source := openSource(t, database)
	first := advance(t, source)
	second := advance(t, source)
	if first.Run == "" || second.Run != first.Run || first.Count != 1 || second.Count != 2 {
		t.Errorf("Advance returned %v and %v, want the counts 1 and 2 of one run", first, second)
	}
	expectReached(t, source, first, true)
	expectReached(t, source, second, true)
	expectReached(t, source, opendivdb.Position{Run: first.Run, Count: 3}, false)
	expectReached(t, source, opendivdb.Position{Run: "another", Count: 1}, false)

	reopened := openSource(t, openAgain(t, database, config))
	expectReached(t, reopened, second, true)
	third := advance(t, reopened)
	if third.Run == first.Run || third.Count != 1 {
		t.Errorf("after opening again, Advance returned %v, want the first count of another run", third)
	}
	expectReached(t, reopened, second, true)
	expectReached(t, reopened, opendivdb.Position{Run: first.Run, Count: 3}, false)
}

func TestReachedAfterRestore(t *testing.T) {
	config, restored := opendivdb.Config{Path: t.TempDir()}, opendivdb.Config{Path: t.TempDir()}
	source := openSource(t, open(t, config))
	advance(t, source)
	advance(t, source)
	if err := os.CopyFS(restored.Path, os.DirFS(config.Path)); err != nil {
		t.Fatal(err)
	}
	later := advance(t, source)
	older := openSource(t, open(t, restored))
	if older.ID() != source.ID() {
		t.Error("the restored folder has another ID")
	}
	expectReached(t, older, later, false)
	for range 10 {
		advance(t, older)
	}
	expectReached(t, older, later, false)
}

func TestRunsAreLimited(t *testing.T) {
	folder := t.TempDir()
	const limit = 10_000
	state := identity.State{ID: "main copy", Role: identity.Main}
	for number := range limit {
		state.Runs = append(state.Runs, identity.Run{ID: strconv.Itoa(number), Count: 1})
	}
	if _, err := identity.Create(folder, state); err != nil {
		t.Fatal(err)
	}
	source := openSource(t, open(t, opendivdb.Config{Path: folder}))
	expectReached(t, source, opendivdb.Position{Run: "0", Count: 1}, true)
	position := advance(t, source)
	expectReached(t, source, opendivdb.Position{Run: "0", Count: 1}, false)
	expectReached(t, source, opendivdb.Position{Run: "1", Count: 1}, true)
	expectReached(t, source, position, true)
}

func TestAdvanceWithoutFolder(t *testing.T) {
	folder := t.TempDir()
	source := openSource(t, open(t, opendivdb.Config{Path: folder}))
	position := advance(t, source)
	path := filepath.Join(folder, identityFile)
	rename(t, path, path+" elsewhere")
	if _, err := source.Advance(); !errors.Is(err, opendivdb.ErrIdentity) {
		t.Errorf("Advance returned %v, want ErrIdentity", err)
	}
	rename(t, path+" elsewhere", path)
	if next := advance(t, source); next.Run != position.Run || next.Count <= position.Count {
		t.Errorf("with the file back, Advance returned %v after %v", next, position)
	}
}

// A server can still run for a moment when its database is closed. The next program has the counter then.
func TestAdvanceAfterClose(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	source := openSource(t, database)
	advance(t, source)
	var servers sync.WaitGroup
	for range 4 {
		servers.Go(func() {
			for {
				if _, err := source.Advance(); errors.Is(err, opendivdb.ErrClosed) {
					return
				} else if err != nil {
					t.Errorf("Advance: %v", err)
					return
				}
			}
		})
	}
	time.Sleep(20 * time.Millisecond)
	closeNow(t, database)
	before := contents(t, config.Path)
	servers.Wait()
	if _, err := source.Advance(); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("Advance returned %v, want ErrClosed", err)
	}
	if err := source.Check(); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("Check returned %v, want ErrClosed", err)
	}
	expectUnchanged(t, config.Path, before)
}
