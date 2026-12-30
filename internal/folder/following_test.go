package folder_test

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

func openReplica(t testing.TB, d disk.Disk, path string) *folder.Folder {
	t.Helper()
	opened := lock(t, d, path)
	opened.SetReplica()
	check(t, opened.OpenCollections(flushing))
	return opened
}

// These are moments on the main copy at which a collection was deleted. No time is later than another one for the replica, only different.
var (
	first  = time.Date(2020, time.February, 29, 12, 30, 0, 0, time.UTC)
	second = first.Add(-time.Hour)
	noTime = time.Time{}
)

// onMain returns what the list of the main copy has about a collection.
func onMain(state register.State, deletedAt, finalDeletedAt time.Time) register.Entry {
	return register.Entry{State: state, DeletedAt: deletedAt, FinalDeletedAt: finalDeletedAt, ID: [16]byte{99}}
}

var (
	live          = onMain(register.Live, noTime, noTime)
	deletedFirst  = onMain(register.Deleted, first, noTime)
	removingFirst = onMain(register.Removing, first, first)
	goneFirst     = onMain(register.Gone, first, first)
	liveAgain     = onMain(register.Live, noTime, first)
)

func fruits(entry register.Entry) map[string]register.Entry {
	return map[string]register.Entry{"Fruits": entry}
}

// takeOver expects that nothing is in the way.
func takeOver(t testing.TB, f *folder.Folder, marks map[string]register.Entry) folder.Taken {
	t.Helper()
	taken, err := f.TakeOver(marks)
	if err != nil || len(taken.Blocked) != 0 {
		t.Fatalf("TakeOver(%+v) returned %+v, %v", marks, taken, err)
	}
	return taken
}

func listed(t testing.TB, f *folder.Folder) map[string]register.Entry {
	t.Helper()
	entries, err := f.Listed()
	check(t, err)
	return entries
}

// The collection is damaged, or has another key, so it is not in the list. Whoever hears of the deletion must learn that there are files. They
// must stay, because nobody knows whether they are a copy.
func TestDeletionOfUnlistedFiles(t *testing.T) {
	path, settings := t.TempDir(), withKeys(newKeys(t, "right"))
	f := open(t, disk.System{}, path, settings)
	create(t, f, "Orders")
	check(t, f.Close())
	copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", withKeys(newKeys(t, "another"))))
	before := everythingIn(t, filepath.Join(path, "Fruits"))
	check(t, os.Mkdir(filepath.Join(path, "Empty"), 0o755))
	unreadable := errors.New("the folder cannot be read")
	d := hookedDisk{Disk: disk.System{}, before: func(operation, listed string) error {
		if operation == "list" && filepath.Base(listed) == "Unreadable" {
			return unreadable
		}
		return nil
	}}
	check(t, os.Mkdir(filepath.Join(path, "Unreadable"), 0o755))
	f = lock(t, d, path)
	f.SetReplica()
	check(t, f.OpenCollections(settings))
	marks := make(map[string]register.Entry)
	isAbsent := map[string]bool{"Fruits": false, "Unreadable": false, "Empty": true, "Never copied": true}
	for name := range isAbsent {
		marks[name] = deletedFirst
	}
	takeOver(t, f, marks)
	for name, want := range isAbsent {
		if got := deletionOf(t, f, name).IsAbsent; got != want {
			t.Errorf("IsAbsent of %s is %t, want %t", name, got, want)
		}
	}
	taken, err := f.TakeOver(fruits(goneFirst))
	if err != nil || !errors.Is(taken.Blocked["Fruits"], shelf.ErrUncertain) {
		t.Errorf("TakeOver returned %+v, %v, want that Fruits is blocked with ErrUncertain", taken, err)
	}
	expectUnchanged(t, filepath.Join(path, "Fruits"), before)
}

// Only files that the replica could open once are its copy. What others say about themselves does not count, whatever the main copy does.
func TestUnlistedFilesAreNeverRemoved(t *testing.T) {
	deletedAgain, goneAgain := onMain(register.Deleted, second, noTime), onMain(register.Gone, second, second)
	for name, marks := range map[string][]register.Entry{
		"restored":               {deletedFirst, live, deletedAgain, goneAgain},
		"restored twice":         {deletedFirst, live, deletedAgain, live, deletedFirst, goneFirst},
		"deleted again":          {deletedFirst, deletedAgain, goneAgain},
		"deleted once and final": {deletedFirst, goneFirst},
	} {
		for _, key := range []string{"right", "another"} { // With the right key, the files are damaged.
			for _, isOpenedAgain := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, %s key, opened again %t", name, key, isOpenedAgain), func(t *testing.T) {
					path, settings := t.TempDir(), withKeys(newKeys(t, "right"))
					f := open(t, disk.System{}, path, settings)
					create(t, f, "Orders")
					check(t, f.Close())
					copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", withKeys(newKeys(t, key))))
					if key == "right" {
						damageJournals(t, filepath.Join(path, "Fruits"))
					}
					before := everythingIn(t, filepath.Join(path, "Fruits"))
					openCopy := func() {
						f = lock(t, disk.System{}, path)
						f.SetReplica()
						check(t, f.OpenCollections(settings))
					}
					openCopy()
					var taken folder.Taken
					for _, mark := range marks {
						var err error
						taken, err = f.TakeOver(fruits(mark))
						check(t, err)
						if isOpenedAgain {
							check(t, f.Close())
							openCopy()
						}
					}
					if err := taken.Blocked["Fruits"]; !errors.Is(err, shelf.ErrUncertain) {
						t.Errorf("Fruits is blocked with %v, want ErrUncertain", err)
					}
					expectUnchanged(t, filepath.Join(path, "Fruits"), before)
				})
			}
		}
	}
}

// damageJournals leaves only the headers, which say what the ID of the collection is.
func damageJournals(t testing.TB, collection string) {
	t.Helper()
	journals, err := filepath.Glob(filepath.Join(collection, "*.journal"))
	check(t, err)
	if len(journals) == 0 {
		t.Fatal("there is no journal")
	}
	for _, journal := range journals {
		content, err := os.ReadFile(journal)
		check(t, err)
		for position := 60; position < len(content); position++ {
			content[position] ^= 0x55
		}
		check(t, os.WriteFile(journal, content, 0o644))
	}
}

// A volume that arrives after the restoration has a collection that can be opened, so the replica knows its ID from then on.
func TestFilesThatArriveAfterRestoration(t *testing.T) {
	path, settings := t.TempDir(), withKeys(newKeys(t, "right"))
	f := openReplica(t, disk.System{}, path)
	check(t, f.Close())
	f = lock(t, disk.System{}, path)
	f.SetReplica()
	check(t, f.OpenCollections(settings))
	takeOver(t, f, fruits(deletedFirst))
	takeOver(t, f, fruits(live))
	copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", settings))
	takeOver(t, f, fruits(onMain(register.Deleted, second, noTime)))
	if entry := listed(t, f)["Fruits"]; entry.ID == [16]byte{} || !entry.IsCounted {
		t.Errorf("the entry is %+v, want one with an ID and a number of documents", entry)
	}
	taken := takeOver(t, f, fruits(onMain(register.Gone, second, second)))
	if !slices.Equal(taken.Removed, []string{"Fruits"}) {
		t.Errorf("TakeOver returned %+v, want that Fruits was removed", taken)
	}
}

// Whatever happens in between, a replica has the list from before or from after. Its other collections are as they were.
func TestForgetAbsentAfterEveryInterruption(t *testing.T) {
	for operations, isDone := 0, false; !isDone; operations++ {
		d := newDisk(uint64(operations))
		f := openReplica(t, d, "db")
		create(t, f, "Orders")
		takeOver(t, f, fruits(deletedFirst))
		takeOver(t, f, fruits(live))
		check(t, f.Close())
		if state := listedIn(t, d)["Fruits"].State; state != register.Live {
			t.Fatalf("the list says that Fruits is %q, want live", state)
		}
		f = lock(t, d, "db")
		d.StopAfter(operations)
		forgotten, err := f.ForgetAbsent(nil)
		isDone = err == nil
		if want := []string{"Fruits"}; isDone && !slices.Equal(forgotten, want) || !isDone && forgotten != nil {
			t.Errorf("after %d operations, ForgetAbsent returned %q, %v, want %q or an error", operations, forgotten, err, want)
		}
		_ = f.Close()
		d.FailPower()
		_, isListed := listedIn(t, d)["Fruits"]
		if isListed && isDone {
			t.Errorf("after %d operations, Fruits is still in the list", operations)
		}
		f = openReplica(t, d, "db")
		expectCollection(t, f, "Orders")
		if isListed {
			expectError(t, f, "Fruits", folder.ErrMissing)
		} else {
			expectMissing(t, f, "Fruits")
		}
		check(t, f.Close())
		f = lock(t, d, "db")
		_, err = f.ForgetAbsent(nil)
		check(t, err)
		check(t, f.Close())
		f = open(t, d, "db", flushing) // It is an ordinary database now.
		create(t, f, "Fruits")
		expectCollection(t, f, "Orders")
		check(t, f.Close())
	}
}

func listedIn(t testing.TB, d disk.Disk) map[string]register.Entry {
	t.Helper()
	entries, err := register.Read(d, "db")
	check(t, err)
	return entries
}

func nameOf(deletedAt time.Time) string {
	return map[time.Time]string{noTime: "", first: " first", second: " second"}[deletedAt.UTC()]
}

// describe returns what the list of a replica has about Fruits, and whether its document is there.
func describe(t testing.TB, f *folder.Folder, d disk.Disk, path string) string {
	t.Helper()
	entry := listed(t, f)["Fruits"]
	described := "not listed"
	if entry.State != "" {
		described = string(entry.State) + nameOf(entry.DeletedAt)
	}
	if files, err := d.Entries(filepath.Join(path, "Fruits")); err == nil && len(files) > 1 {
		return described + ", files"
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return described
}

// starts are the states in which the collection of a replica can be.
var starts = map[string]func(t testing.TB, f *folder.Folder){
	"not listed":  func(testing.TB, *folder.Folder) {},
	"live, files": func(t testing.TB, f *folder.Folder) { create(t, f, "Fruits") },
	"deleted first, files": func(t testing.TB, f *folder.Folder) {
		create(t, f, "Fruits")
		takeOver(t, f, fruits(deletedFirst))
	},
	"deleted, files": func(t testing.TB, f *folder.Folder) {
		create(t, f, "Fruits")
		takeOver(t, f, fruits(onMain(register.Deleted, noTime, noTime)))
	},
	"deleted first": func(t testing.TB, f *folder.Folder) { takeOver(t, f, fruits(deletedFirst)) },
	"gone first": func(t testing.TB, f *folder.Folder) {
		takeOver(t, f, fruits(deletedFirst))
		takeOver(t, f, fruits(goneFirst))
	},
}

// A replica removes files only if it took over a deletion, and the main copy says that exactly this one is final.
func TestTakeOver(t *testing.T) {
	const missed = "missed"
	for start, results := range map[string]map[register.Entry][]string{
		"live, files": {
			live:                                    {"live, files"},
			liveAgain:                               {"live, files"},
			deletedFirst:                            {"deleted first, files"},
			removingFirst:                           {"live, files", missed},
			goneFirst:                               {"live, files", missed},
			onMain(register.Deleted, second, first): {"deleted second, files"},
		},
		"deleted first, files": {
			live:                                     {"live, files"},
			onMain(register.Live, noTime, second):    {"live, files"},
			liveAgain:                                {"gone first"},
			deletedFirst:                             {"deleted first, files"},
			onMain(register.Deleted, first, second):  {"deleted first, files"},
			onMain(register.Deleted, second, noTime): {"deleted second, files"},
			onMain(register.Deleted, second, first):  {"deleted second"},
			removingFirst:                            {"gone first"},
			goneFirst:                                {"gone first"},
			onMain(register.Removing, second, second): {"deleted first, files", missed},
			onMain(register.Gone, second, second):     {"deleted first, files", missed},
		},
		"deleted, files": {
			live: {"live, files"}, liveAgain: {"live, files"}, deletedFirst: {"deleted first, files"}, goneFirst: {"deleted, files", missed},
			onMain(register.Gone, noTime, noTime): {"deleted, files", missed},
		},
		"deleted first": {
			live: {"live"}, liveAgain: {"gone first"}, goneFirst: {"gone first"}, onMain(register.Deleted, second, first): {"deleted second"},
			onMain(register.Gone, second, second): {"deleted first"},
		},
		"not listed": {
			live: {"not listed"}, liveAgain: {"not listed"}, removingFirst: {"not listed"}, goneFirst: {"not listed"},
			deletedFirst: {"deleted first"}, onMain(register.Deleted, second, first): {"deleted second"},
		},
		"gone first": {
			live: {"gone first"}, liveAgain: {"gone first"}, removingFirst: {"gone first"}, goneFirst: {"gone first"},
			onMain(register.Gone, second, second): {"gone first"}, onMain(register.Deleted, second, first): {"deleted second"},
			deletedFirst: {"deleted first"},
		},
	} {
		for mark, want := range results {
			name := fmt.Sprintf("%s, then %s%s, final%s", start, mark.State, nameOf(mark.DeletedAt), nameOf(mark.FinalDeletedAt))
			t.Run(name, func(t *testing.T) {
				d := newDisk(1)
				f := openReplica(t, d, "db")
				starts[start](t, f)
				create(t, f, "Orders")
				before := listed(t, f)["Fruits"]
				isNew := f.HasNewMarks(fruits(mark))
				if after := listed(t, f)["Fruits"]; after != before {
					t.Errorf("HasNewMarks changed the entry from %+v to %+v", before, after)
				}
				taken := takeOver(t, f, fruits(mark))
				for range 2 {
					if got := describe(t, f, d, "db"); got != want[0] {
						t.Errorf("there is %q, want %q", got, want[0])
					}
					if isMissed := len(want) > 1; isMissed != slices.Contains(taken.Missed, "Fruits") {
						t.Errorf("TakeOver did %+v", taken)
					}
					if f.HasNewMarks(fruits(mark)) {
						t.Error("the same mark is still new")
					}
					if taken = takeOver(t, f, fruits(mark)); len(taken.Removed)+len(taken.Restored) != 0 {
						t.Errorf("taking over the same mark did %+v", taken)
					}
					expectCollection(t, f, "Orders")
					check(t, f.Close())
					f = openReplica(t, d, "db")
				}
				if isChanged := listed(t, f)["Fruits"] != before; isNew != isChanged {
					t.Errorf("HasNewMarks returned %t, and the entry was %+v and is %+v", isNew, before, listed(t, f)["Fruits"])
				}
			})
		}
	}
}

func TestTakeOverTellsWhatItDid(t *testing.T) {
	f := openReplica(t, newDisk(1), "db")
	starts["live, files"](t, f)
	expect := func(mark register.Entry, removed, restored, missed []string) {
		t.Helper()
		taken := takeOver(t, f, fruits(mark))
		if !slices.Equal(taken.Removed, removed) || !slices.Equal(taken.Restored, restored) || !slices.Equal(taken.Missed, missed) {
			t.Errorf("%+v did %+v, want %q removed, %q restored and %q missed", mark, taken, removed, restored, missed)
		}
	}
	expect(deletedFirst, nil, nil, nil)
	expectDeleted(t, f, "Fruits")
	expect(live, nil, []string{"Fruits"}, nil)
	expectCollection(t, f, "Fruits")
	expect(deletedFirst, nil, nil, nil)
	expect(liveAgain, []string{"Fruits"}, nil, nil)
	expectMissing(t, f, "Fruits")
	create(t, f, "Fruits")
	expect(liveAgain, nil, nil, nil)
	expect(goneFirst, nil, nil, []string{"Fruits"})
	expectCollection(t, f, "Fruits")
}

// Somebody can put an old list back on the main copy, which knows only the deletion of the earlier collection. The replica has carried that out
// already, so what it has now is from the newer collection. Nobody deleted that.
func TestDeletionIsCarriedOutOnce(t *testing.T) {
	const deletedAgain, missed = "deleted first, files", "missed"
	for mark, want := range map[register.Entry][]string{
		live:                                     {"live, files"},
		deletedFirst:                             {deletedAgain},
		removingFirst:                            {deletedAgain, missed},
		goneFirst:                                {deletedAgain, missed},
		liveAgain:                                {deletedAgain, missed},
		onMain(register.Deleted, second, noTime): {"deleted second, files"},
		onMain(register.Deleted, second, first):  {deletedAgain, missed},
	} {
		d := newDisk(1)
		f := openReplica(t, d, "db")
		starts[deletedAgain](t, f)
		takeOver(t, f, fruits(liveAgain))
		create(t, f, "Fruits")
		takeOver(t, f, fruits(deletedFirst))
		taken := takeOver(t, f, fruits(mark))
		if got := describe(t, f, d, "db"); got != want[0] || len(taken.Removed) != 0 || slices.Contains(taken.Missed, "Fruits") != (len(want) > 1) {
			t.Errorf("after %+v, there is %q, and TakeOver did %+v, want %q", mark, got, taken, want)
		}
	}
}

// If the replica has nothing of the newer collection, there is nothing to protect. It must go on like the main copy.
func TestDeletionIsCarriedOutWithoutFiles(t *testing.T) {
	for mark, want := range map[register.Entry]string{
		liveAgain: "live", goneFirst: "deleted first", onMain(register.Deleted, second, first): "deleted second",
	} {
		d := newDisk(1)
		f := openReplica(t, d, "db")
		starts["gone first"](t, f)
		takeOver(t, f, fruits(deletedFirst))
		if taken := takeOver(t, f, fruits(mark)); describe(t, f, d, "db") != want || len(taken.Missed) != 0 {
			t.Errorf("after %+v, there is %q, and TakeOver did %+v, want %q", mark, describe(t, f, d, "db"), taken, want)
		}
	}
}

// Nothing may be concluded from a name that is not among the marks.
func TestNoMarkChangesNothing(t *testing.T) {
	for name, start := range starts {
		d := newDisk(1)
		f := openReplica(t, d, "db")
		start(t, f)
		before := listed(t, f)
		for _, marks := range []map[string]register.Entry{nil, {}, {"Orders": goneFirst}} {
			if f.HasNewMarks(marks) {
				t.Errorf("%s: %v is something new", name, marks)
			}
			takeOver(t, f, marks)
			if !maps.Equal(listed(t, f), before) || describe(t, f, d, "db") != name {
				t.Errorf("%s: without a mark, there is %s", name, describe(t, f, d, "db"))
			}
		}
	}
}

// What nobody can understand may not be taken for anything else.
func TestUnknownMark(t *testing.T) {
	d := newDisk(1)
	f := openReplica(t, d, "db")
	starts["deleted first, files"](t, f)
	for _, state := range []register.State{"", "archived"} {
		marks := map[string]register.Entry{"Another": deletedFirst, "Fruits": onMain(state, noTime, first), "Zoo": deletedFirst}
		if taken, err := f.TakeOver(marks); err == nil {
			t.Errorf("the state %q was taken over: %+v", state, taken)
		}
		if len(listed(t, f)) != 1 || describe(t, f, d, "db") != "deleted first, files" {
			t.Errorf("after an unknown state, the list is %+v", listed(t, f))
		}
	}
	check(t, f.Close())
	if taken, err := f.TakeOver(fruits(goneFirst)); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("after Close, TakeOver returned %+v, %v", taken, err)
	}
}

// Without its list, the replica does not know which deletions it took over, so it keeps everything.
func TestReplicaLostItsList(t *testing.T) {
	path := t.TempDir()
	f := openReplica(t, disk.System{}, path)
	starts["deleted first, files"](t, f)
	check(t, f.Close())
	for _, name := range register.FileNames {
		check(t, os.Remove(filepath.Join(path, name)))
	}
	f = openReplica(t, disk.System{}, path)
	if taken := takeOver(t, f, fruits(goneFirst)); !slices.Equal(taken.Missed, []string{"Fruits"}) {
		t.Errorf("TakeOver did %+v", taken)
	}
	expectCollection(t, f, "Fruits")
}

// A replica that misses the collection itself keeps no copy of it, so it must not say so.
func TestMissedDeletionWithoutFiles(t *testing.T) {
	path := t.TempDir()
	f := openReplica(t, disk.System{}, path)
	starts["live, files"](t, f)
	check(t, f.Close())
	check(t, os.RemoveAll(filepath.Join(path, "Fruits")))
	f = openReplica(t, disk.System{}, path)
	if f.HasNewMarks(fruits(goneFirst)) {
		t.Error("there is something new for a collection without files")
	}
	if taken := takeOver(t, f, fruits(goneFirst)); len(taken.Missed)+len(taken.Removed) != 0 {
		t.Errorf("TakeOver did %+v", taken)
	}
	expectError(t, f, "Fruits", folder.ErrMissing)
}

// The replica has another ID than the main copy, and must find its own files with it when they are removed.
func TestReplicaKeepsItsOwnID(t *testing.T) {
	path := t.TempDir()
	f := openReplica(t, disk.System{}, path)
	starts["live, files"](t, f)
	id, err := shelf.IDOf(disk.System{}, filepath.Join(path, "Fruits"))
	check(t, err)
	for _, mark := range []register.Entry{deletedFirst, live, deletedFirst} {
		takeOver(t, f, fruits(mark))
		if got := listed(t, f)["Fruits"].ID; got != id {
			t.Errorf("after %+v, the ID is %x, want %x", mark, got, id)
		}
	}
	if deleted := deletionOf(t, f, "Fruits"); !deleted.IsCounted || deleted.Documents != 1 || deleted.IsAbsent || !deleted.DeletedAt.Equal(first) {
		t.Errorf("the deletion is %+v", deleted)
	}
}

func TestReplicaTakesTheTime(t *testing.T) {
	d := newDisk(1)
	f := openReplica(t, d, "db")
	starts["deleted first, files"](t, f)
	mark := deletedFirst
	for _, passed := range []time.Duration{time.Hour, 3 * time.Hour, 2 * time.Hour} {
		mark.Passed = passed
		if f.HasNewMarks(fruits(mark)) {
			t.Error("the time is taken for a new mark")
		}
		takeOver(t, f, fruits(mark))
		for range 2 {
			if deleted := deletionOf(t, f, "Fruits"); deleted.Passed != passed || deleted.Documents != 1 {
				t.Errorf("the deletion is %+v, want %v", deleted, passed)
			}
			check(t, f.Close())
			f = openReplica(t, d, "db")
		}
	}
}

// If the files cannot be removed, nothing of a new collection can get between them. Each attempt says why, until it succeeds. Only then, the
// replica goes on with what the main copy has now.
func TestReplicaCannotRemove(t *testing.T) {
	deletedAgain := onMain(register.Deleted, second, first)
	for _, mark := range []register.Entry{liveAgain, goneFirst, deletedAgain} {
		path, away := t.TempDir(), filepath.Join(t.TempDir(), "away")
		place := filepath.Join(path, "Fruits")
		f := openReplica(t, disk.System{}, path)
		starts["deleted first, files"](t, f)
		check(t, f.Close())
		check(t, os.Rename(place, away))
		check(t, os.Mkdir(place, 0o755)) // The volume is away.
		f = openReplica(t, disk.System{}, path)
		if !f.HasNewMarks(fruits(mark)) {
			t.Error("the end of the deletion is not new")
		}
		for range 3 {
			taken, err := f.TakeOver(fruits(mark))
			if err != nil || !errors.Is(taken.Blocked["Fruits"], shelf.ErrNoFiles) || len(taken.Removed) != 0 {
				t.Errorf("TakeOver returned %+v, %v", taken, err)
			}
			if f.HasNewMarks(fruits(mark)) {
				t.Error("another attempt is taken for something new")
			}
			if _, err := f.CreateCollection("Fruits"); !errors.Is(err, folder.ErrDeleted) {
				t.Errorf("CreateCollection returned %v, want ErrDeleted", err)
			}
			check(t, f.Close())
			f = openReplica(t, disk.System{}, path)
		}
		check(t, os.Remove(place))
		check(t, os.Rename(away, place))
		if taken := takeOver(t, f, fruits(mark)); !slices.Equal(taken.Removed, []string{"Fruits"}) {
			t.Errorf("TakeOver did %+v", taken)
		}
		if got := describe(t, f, disk.System{}, path); got != "gone first" {
			t.Errorf("after the removal, there is %s", got)
		}
		if isNew := mark == deletedAgain; f.HasNewMarks(fruits(mark)) != isNew {
			t.Errorf("after the removal, HasNewMarks returned %t", !isNew)
		}
	}
}

// If the list cannot be written, nothing else happens.
func TestTakeOverWithoutTheList(t *testing.T) {
	for _, test := range []struct {
		start string
		mark  register.Entry
	}{{"live, files", deletedFirst}, {"deleted first, files", live}, {"deleted first, files", goneFirst}, {"deleted first, files", liveAgain}} {
		d := newDisk(1)
		f := openReplica(t, d, "db")
		starts[test.start](t, f)
		d.SetFailures(1)
		if taken, err := f.TakeOver(fruits(test.mark)); err == nil {
			t.Errorf("TakeOver returned %+v without an error", taken)
		}
		d.SetFailures(0)
		if got := describe(t, f, d, "db"); got != test.start {
			t.Errorf("after a failure, there is %s", got)
		}
		takeOver(t, f, fruits(test.mark))
	}
}

// The replica is stopped after every operation, and the main copy says the same again.
func TestEveryInterruptionOfTakeOver(t *testing.T) {
	for _, test := range []struct {
		start string
		mark  register.Entry
		// possible is what can be there before, in between and after.
		possible []string
	}{
		{"live, files", deletedFirst, []string{"live, files", "deleted first, files"}},
		{"deleted first, files", live, []string{"deleted first, files", "live, files"}},
		{"deleted first, files", liveAgain, []string{"deleted first, files", "removing first, files", "removing first", "gone first"}},
		{"deleted first, files", goneFirst, []string{"deleted first, files", "removing first, files", "removing first", "gone first"}},
		{"deleted first, files", onMain(register.Deleted, second, first), []string{
			"deleted first, files", "removing first, files", "removing first", "gone first", "deleted second",
		}},
		{"not listed", deletedFirst, []string{"not listed", "deleted first"}},
	} {
		for _, isPowerFailure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, then %s, power failure %t", test.start, test.possible[len(test.possible)-1], isPowerFailure), func(t *testing.T) {
				rounds := uint64(1)
				if isPowerFailure {
					rounds = 5
				}
				for seed := range rounds {
					for operations, isDone := 0, false; !isDone; operations++ {
						d := newDisk(seed)
						f := openReplica(t, d, "db")
						starts[test.start](t, f)
						create(t, f, "Orders")
						d.StopAfter(operations)
						taken, err := f.TakeOver(fruits(test.mark))
						err = errors.Join(err, taken.Blocked["Fruits"])
						_ = f.Close()
						_, stopped := d.Entries("db")
						isDone = stopped == nil
						if isPowerFailure {
							d.FailPower()
						} else {
							d.Restart()
						}
						f = openReplica(t, d, "db")
						got := describe(t, f, d, "db")
						if place := slices.Index(test.possible, got); place < 0 || err == nil && place != len(test.possible)-1 {
							t.Fatalf("stopped after %d operations with %v, there is %q", operations, err, got)
						}
						expectCollection(t, f, "Orders")
						for range 2 { // After an interrupted removal, the first time only ends that.
							takeOver(t, f, fruits(test.mark))
						}
						if got := describe(t, f, d, "db"); got != test.possible[len(test.possible)-1] {
							t.Fatalf("stopped after %d operations and taken over again, there is %q", operations, got)
						}
						check(t, f.Close())
					}
				}
			})
		}
	}
}

// Files that this replica never had in use can be anything. Nobody may remove them because of a collection with the same name.
func TestReplicaLeavesUnknownFiles(t *testing.T) {
	path, settings := t.TempDir(), withKeys(newKeys(t, "right"))
	f := open(t, disk.System{}, path, settings)
	create(t, f, "Orders")
	check(t, f.Close())
	copyTo(t, filepath.Join(path, "Fruits"), elsewhere(t, "Fruits", withKeys(newKeys(t, "another"))))
	f = lock(t, disk.System{}, path)
	f.SetReplica()
	check(t, f.OpenCollections(settings))
	before := everythingIn(t, filepath.Join(path, "Fruits"))
	for _, mark := range []register.Entry{live, goneFirst, deletedFirst, goneFirst} {
		isTakenOver := listed(t, f)["Fruits"].State == register.Deleted
		taken, err := f.TakeOver(fruits(mark))
		check(t, err)
		if isTakenOver != errors.Is(taken.Blocked["Fruits"], shelf.ErrUncertain) || len(taken.Removed) != 0 {
			t.Errorf("%+v did %+v", mark, taken)
		}
		expectUnchanged(t, filepath.Join(path, "Fruits"), before)
	}
}
