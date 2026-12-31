package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

func (s *system) makeFolder(collection string) {
	s.Helper()
	if err := os.MkdirAll(filepath.Join(s.data(), collection), 0o700); err != nil {
		s.Fatal(err)
	}
}

// Not every error of the storage has its path in the way in which those of the operating system have it.
func TestReasonsShowNoPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newMemoryService(t)
		running.database = databaseFolder{path: "/secret/path", Closer: closer(func() error {
			return fmt.Errorf("closing collection: %s was replaced", "/secret/path/Fruits/0000000001.data")
		})}
		_, err := running.run(sendSignal)
		checkNotShown(t, err, "/secret/path")
		if len(running.log.lines("/secret/path")) > 0 || len(running.log.lines("database.path/Fruits/0000000001.data was replaced")) != 1 {
			t.Errorf("the log is:\n%s", running.log)
		}
	})
}

// Otherwise, only clients that ask for the collection would find out.
func TestUnusableCollectionsAreNamedAtTheStart(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	main.writeDirectly("Fruits", "apple")
	serving := main.serve()
	serving.expectNone("cannot be used")
	serving.stop()
	if err := os.Symlink(filepath.Join(main.folder, "nowhere"), filepath.Join(main.data(), "Lost")); err != nil {
		t.Fatal(err)
	}
	main.makeFolder("Old")
	writeFile(t, "{}", main.data(), "Old", "apple")
	for _, name := range []string{"Lost", "Old"} {
		testdamage.List(t, disk.System{}, main.data(), name, testdamage.Begun)
	}
	serving = main.serve()
	serving.waitFor("level=WARN", "cannot be used", "collection=Lost", "no such file")
	serving.waitFor("level=WARN", "cannot be used", "collection=Old", "none of version 4")
	if log := serving.String(); strings.LastIndex(log, "cannot be used") > strings.Index(log, "can connect") {
		t.Error("the collections are named after the line that says that clients can connect")
	}
	serving.expectNone("cannot be used", "collection=Fruits")
	serving.expectNone("cannot be used", main.folder)
}

// A folder that somebody copied into the database looks like a collection, but nobody can use it.
func TestUnlistedIsAWarning(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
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

// Nothing of a missing collection can be used until its owner does something, so whoever watches the log for errors must see it.
func TestMissingCollectionsAreErrors(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	for _, name := range []string{"Damaged", "Lost"} {
		main.writeDirectly(name, "apple")
	}
	if err := os.RemoveAll(filepath.Join(main.data(), "Lost")); err != nil {
		t.Fatal(err)
	}
	journals, err := filepath.Glob(filepath.Join(main.data(), "Damaged", "*.journal"))
	if err != nil || len(journals) == 0 {
		t.Fatalf("the journals are %q, %v", journals, err)
	}
	for _, journal := range journals {
		writeFile(t, "damaged", journal)
	}
	serving := main.serve()
	serving.waitFor("level=ERROR", "a collection cannot be used", "collection=Lost", "the collection is missing", "Bring its folder back")
	serving.waitFor("level=WARN", "a collection cannot be used", "collection=Damaged")
	if found := serving.lines("level=ERROR"); len(found) != 1 {
		t.Errorf("there are other errors in the log: %q", found)
	}
}
