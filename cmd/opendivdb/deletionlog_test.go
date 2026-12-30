package main

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

func TestDeletionLog(t *testing.T) {
	printed := &output{news: make(chan struct{})}
	log := logDeletions(slog.New(slog.NewTextHandler(printed, nil)), "/secret/path")
	inUse := fmt.Errorf("removing file: %w", &fs.PathError{Op: "remove", Path: "/secret/path/Fruits/1.data", Err: errors.New("in use")})
	shared := errors.New("/secret/path/Fruits is shared")
	for _, change := range []struct {
		collection string
		state      opendivdb.MarkState
		reason     error
	}{
		{"Fruits", opendivdb.MarkDeleted, nil},
		{"Fruits", opendivdb.MarkLive, nil},
		{"Fruits", opendivdb.MarkRemoving, inUse},
		{"Fruits", opendivdb.MarkRemoving, inUse}, // Only another reason or another collection is worth a line.
		{"Herbs", opendivdb.MarkRemoving, inUse},
		{"Fruits", opendivdb.MarkRemoving, shared},
		{"Fruits", opendivdb.MarkRemoving, inUse},
		{"Fruits", opendivdb.MarkGone, nil},
		{"Fruits", opendivdb.MarkRemoving, inUse},
	} {
		log(change.collection, change.state, change.reason)
	}
	var lines []string
	for _, line := range printed.lines() {
		_, line, _ = strings.Cut(line, " ") // The time.
		lines = append(lines, line)
	}
	const failed = `level=WARN msg="the files of a deleted collection could not be removed. The database goes on trying" collection=`
	want := []string{
		`level=INFO msg="a collection was deleted" collection=Fruits`,
		`level=INFO msg="a deleted collection was restored" collection=Fruits`,
		failed + `Fruits reason="removing file: remove: in use"`,
		failed + `Herbs reason="removing file: remove: in use"`,
		failed + `Fruits reason="database.path/Fruits is shared"`,
		failed + `Fruits reason="removing file: remove: in use"`,
		`level=INFO msg="a deleted collection was removed for ever" collection=Fruits`,
		failed + `Fruits reason="removing file: remove: in use"`,
	}
	if !slices.Equal(lines, want) {
		t.Errorf("the log is\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
}

// changeDeleted changes what the folder of a system says about deleted collections, while no program uses it.
func (s *system) changeDeleted(change func(name string, entry *register.Entry)) {
	s.Helper()
	list, err := register.Load(disk.System{}, s.data())
	if err != nil {
		s.Fatal(err)
	}
	err = list.Change(func(entries map[string]register.Entry) {
		for name, entry := range entries {
			if entry.State == register.Deleted {
				change(name, &entry)
				entries[name] = entry
			}
		}
	})
	if err := errors.Join(err, list.Close()); err != nil {
		s.Fatal(err)
	}
}

func TestDeletionsAreLogged(t *testing.T) {
	t.Parallel()
	main := newSystem(t, withoutBackup)
	serving := main.serve()
	database := main.connect(serving)
	for _, collection := range []string{"Fruits", "Herbs"} {
		main.write(database, collection, "apple")
		if err := database.DeleteCollection(t.Context(), collection); err != nil {
			t.Fatal(err)
		}
		serving.waitFor("a collection was deleted", "collection="+collection)
	}
	serving.stop()
	main.changeDeleted(func(_ string, entry *register.Entry) { entry.Passed = 91 * 24 * time.Hour })
	// An empty folder can be the place of a volume that is away.
	if err := os.Rename(filepath.Join(main.data(), "Herbs"), filepath.Join(main.folder, "away")); err != nil {
		t.Fatal(err)
	}
	main.makeFolder("Herbs")
	serving = main.serve()
	serving.waitFor("a deleted collection was removed for ever", "collection=Fruits")
	serving.waitFor("the files of a deleted collection could not be removed", "collection=Herbs", "remove the folder")
	serving.expectNone(main.data())
	serving.stop()
}
