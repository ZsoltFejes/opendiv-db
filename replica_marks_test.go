package opendivdb_test

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

var deletedOnMain = time.Date(2020, time.February, 29, 12, 30, 0, 0, time.UTC)

func markOf(state opendivdb.MarkState) opendivdb.CollectionMark {
	mark := opendivdb.CollectionMark{Collection: "Fruits", State: state}
	if state != opendivdb.MarkLive {
		mark.DeletedAt = deletedOnMain
	}
	if state == opendivdb.MarkRemoving || state == opendivdb.MarkGone {
		mark.FinalDeletedAt = deletedOnMain
	}
	return mark
}

// madeAgain is the mark of a new collection after the first one with its name was removed.
var madeAgain = opendivdb.CollectionMark{Collection: "Fruits", State: opendivdb.MarkLive, FinalDeletedAt: deletedOnMain}

func takeOver(t testing.TB, replica *opendivdb.Replica, marks ...opendivdb.CollectionMark) opendivdb.Takeover {
	t.Helper()
	done, err := replica.TakeOver(marks)
	if err != nil {
		t.Fatalf("TakeOver: %v", err)
	}
	return done
}

func marksOf(t testing.TB, source *opendivdb.Source) (marks []opendivdb.CollectionMark, revision uint64, changed <-chan struct{}) {
	t.Helper()
	marks, revision, err := source.Marks()
	if err != nil {
		t.Fatalf("Marks: %v", err)
	}
	now, changed, err := source.MarksRevision()
	if err != nil || now != revision {
		t.Fatalf("MarksRevision returned %d, %v, and Marks %d", now, err, revision)
	}
	return marks, revision, changed
}

func TestMarksOfSource(t *testing.T) {
	database := open(t, opendivdb.Config{})
	source := openSource(t, database)
	write(t, database.Collection("Orders"), "one", 1)
	write(t, database.Collection("Fruits"), "apple", 1)
	marks, before, changed := marksOf(t, source)
	want := []opendivdb.CollectionMark{{Collection: "Fruits", State: opendivdb.MarkLive}, {Collection: "Orders", State: opendivdb.MarkLive}}
	if before == 0 || !slices.Equal(marks, want) {
		t.Errorf("Marks returned %+v with revision %d", marks, before)
	}
	deleteCollection(t, database, "Fruits")
	<-changed
	mark, revision, err := source.Mark("Fruits")
	if orders, unchanged, _ := source.Mark("Orders"); err != nil || revision <= before || unchanged > before || orders != marks[1] {
		t.Errorf("Mark returned %+v, %d, %v, and for Orders %+v, %d", mark, revision, err, orders, unchanged)
	}
	marks, after, changed := marksOf(t, source)
	if mark.State != opendivdb.MarkDeleted || mark.Collection != "Fruits" || !mark.DeletedAt.Equal(marks[0].DeletedAt) {
		t.Errorf("Mark returned %+v, and Marks %+v", mark, marks[0])
	}
	if after <= before || len(marks) != 2 || marks[0].State != opendivdb.MarkDeleted || time.Since(marks[0].DeletedAt) > time.Minute {
		t.Errorf("after a deletion, Marks returned %+v with revision %d", marks, after)
	}
	restoreCollection(t, database, "Fruits")
	<-changed
	closeNow(t, database)
	if marks, _, err := source.Marks(); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("after Close, Marks returned %v, %v", marks, err)
	}
	if mark, _, err := source.Mark("Fruits"); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("after Close, Mark returned %v, %v", mark, err)
	}
}

func TestReplicaTakesOverMarks(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	takeOver(t, replica, markOf(opendivdb.MarkLive))
	apple := newDocument("Fruits", "apple", "1")
	store(t, replica, apple)
	if !replica.HasNewMarks([]opendivdb.CollectionMark{markOf(opendivdb.MarkDeleted)}) {
		t.Error("the deletion is not new")
	}
	for range 2 {
		takeOver(t, replica, markOf(opendivdb.MarkDeleted))
		if replica.HasNewMarks([]opendivdb.CollectionMark{markOf(opendivdb.MarkDeleted)}) {
			t.Error("the deletion is still new")
		}
		if err := replica.Store(apple); !errors.Is(err, opendivdb.ErrCollectionDeleted) {
			t.Errorf("Store returned %v, want ErrCollectionDeleted", err)
		}
		if err := replica.Remove("Fruits", "apple"); !errors.Is(err, opendivdb.ErrCollectionDeleted) {
			t.Errorf("Remove returned %v, want ErrCollectionDeleted", err)
		}
		deleted := expectDeletedCollections(t, replica.Database(), "Fruits")
		if !deleted[0].DeletedAt.Equal(deletedOnMain) || deleted[0].Documents != 1 || deleted[0].IsMissing {
			t.Errorf("the deletion is %+v", deleted[0])
		}
		replica = openReplicaAgain(t, replica, config)
	}
	if done := takeOver(t, replica, markOf(opendivdb.MarkLive)); !slices.Equal(done.Restored, []string{"Fruits"}) {
		t.Errorf("the restoration did %+v", done)
	}
	expectDocument(t, replica.Database(), apple)
	if done := takeOver(t, replica, markOf(opendivdb.MarkGone)); !slices.Equal(done.Missed, []string{"Fruits"}) {
		t.Errorf("a deletion that the replica never heard of did %+v", done)
	}
	expectDocument(t, replica.Database(), apple)
	takeOver(t, replica, markOf(opendivdb.MarkDeleted))
	if done := takeOver(t, replica, madeAgain); !slices.Equal(done.Removed, []string{"Fruits"}) {
		t.Errorf("another collection with the same name did %+v", done)
	}
	expectMissing(t, replica.Database(), "Fruits", "apple")
	store(t, replica, newDocument("Fruits", "pear", "1"))
	closeNow(t, replica)
	if done, err := replica.TakeOver(nil); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("after Close, TakeOver returned %+v, %v", done, err)
	}
}

// When a collection is gone for ever, nothing of it is kept any more. Until then, somebody can restore it.
func TestMarkEndsKeep(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	for _, last := range []opendivdb.CollectionMark{markOf(opendivdb.MarkGone), madeAgain} {
		replica := openReplica(t, config)
		takeOver(t, replica, markOf(opendivdb.MarkLive))
		store(t, replica, newDocument("Fruits", "apple", "1"))
		if err := errors.Join(replica.Keep("Fruits"), replica.Keep("Orders")); err != nil {
			t.Fatal(err)
		}
		takeOver(t, replica, markOf(opendivdb.MarkDeleted))
		takeOver(t, replica) // Nothing is known about Orders.
		if kept := replica.Kept(); !slices.Equal(kept, []string{"Fruits", "Orders"}) {
			t.Errorf("after the deletion, Kept returned %q", kept)
		}
		takeOver(t, replica, last)
		replica = openReplicaAgain(t, replica, config)
		if kept := replica.Kept(); !slices.Equal(kept, []string{"Orders"}) {
			t.Errorf("after %+v, Kept returned %q", last, kept)
		}
		closeNow(t, replica)
		config = opendivdb.Config{Path: t.TempDir()}
	}
}

func noteMissing(t testing.TB, replica *opendivdb.Replica, collection string, isMissing bool) {
	t.Helper()
	if err := replica.NoteMissing(collection, isMissing); err != nil {
		t.Fatalf("NoteMissing: %v", err)
	}
}

func expectMissingOnMain(t testing.TB, when string, replica *opendivdb.Replica, want ...string) {
	t.Helper()
	if missing := replica.MissingOnMain(); !slices.Equal(missing, want) {
		t.Errorf("%s: MissingOnMain returned %q, want %q", when, missing, want)
	}
}

func TestMissingOnMain(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	noteMissing(t, replica, "Orders", false)
	for _, name := range []string{"Orders", "Fruits", "Orders", "Nuts"} {
		noteMissing(t, replica, name, true)
	}
	noteMissing(t, replica, "Nuts", false)
	replica = openReplicaAgain(t, replica, config)
	expectMissingOnMain(t, "opened again", replica, "Fruits", "Orders")
	takeOver(t, replica, markOf(opendivdb.MarkLive))
	expectMissingOnMain(t, "still in the list", replica, "Fruits", "Orders")
	takeOver(t, replica, markOf(opendivdb.MarkDeleted))
	expectMissingOnMain(t, "deleted", replica, "Orders")
	closeNow(t, replica)
	if err := replica.NoteMissing("Orders", false); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("after Close, NoteMissing returned %v", err)
	}
	expectMissingOnMain(t, "closed", replica, "Orders")
}

func TestPromotion(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: strings.Repeat("secret", 6)}
	replica := openReplica(t, config)
	mark := func(name string, state opendivdb.MarkState) opendivdb.CollectionMark {
		mark := markOf(state)
		mark.Collection = name
		if state == opendivdb.MarkDeleted {
			mark.Passed = 30 * 24 * time.Hour
		}
		return mark
	}
	names := []string{"Deleted", "Gone", "Kept", "Kept and deleted", "Lives", "Missing"}
	for _, name := range names {
		takeOver(t, replica, mark(name, opendivdb.MarkLive))
		store(t, replica, newDocument(name, "apple", "1"))
		store(t, replica, newDocument(name, "pear", "1"))
	}
	for _, name := range []string{"Kept", "Kept and deleted"} {
		if err := replica.Keep(name); err != nil {
			t.Fatal(err)
		}
	}
	noteMissing(t, replica, "Missing", true)
	noteMissing(t, replica, "Missing and never copied", true)
	noteMissing(t, replica, "Never copied", true)
	takeOver(t, replica, mark("Deleted", opendivdb.MarkDeleted), mark("Kept and deleted", opendivdb.MarkDeleted),
		mark("Never copied", opendivdb.MarkDeleted), mark("Gone", opendivdb.MarkDeleted))
	takeOver(t, replica, mark("Gone", opendivdb.MarkGone))
	closeNow(t, replica)
	promotion, err := opendivdb.Promote(config.Path)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	deleted := func(name string, documents int, isMissing bool) opendivdb.PromotedDeletion {
		return opendivdb.PromotedDeletion{
			Name: name, DeletedAt: deletedOnMain, Passed: 30 * 24 * time.Hour, Documents: documents, IsMissing: isMissing,
		}
	}
	wantDeleted := []opendivdb.PromotedDeletion{deleted("Deleted", 2, false), deleted("Kept and deleted", 2, false), deleted("Never copied", -1, true)}
	if !slices.Equal(promotion.Deleted, wantDeleted) {
		t.Errorf("the deleted collections are %+v, want %+v", promotion.Deleted, wantDeleted)
	}
	if want := []string{"Missing"}; !slices.Equal(promotion.Missing, want) {
		t.Errorf("the missing collections are %q, want %q", promotion.Missing, want)
	}
	if want := []string{"Kept"}; !slices.Equal(promotion.Kept, want) {
		t.Errorf("the kept collections are %q, want %q", promotion.Kept, want)
	}
	if want := []string{"Missing and never copied"}; !slices.Equal(promotion.NotHere, want) {
		t.Errorf("the collections %q are not here, want %q", promotion.NotHere, want)
	}
	config.KeepDeleted = 40 * 24 * time.Hour
	database := open(t, config)
	for _, collection := range expectDeletedCollections(t, database, "Deleted", "Kept and deleted", "Never copied") {
		if left := collection.TimeLeft; left > 10*24*time.Hour || left < 10*24*time.Hour-time.Minute {
			t.Errorf("%s can be restored for %v", collection.Name, left)
		}
	}
	restoreCollection(t, database, "Deleted")
	read(t, database.Collection("Deleted"), "pear")
	restoreCollection(t, database, "Never copied")
	expectMissingCollection(t, database, "Never copied")
}

// In a replica, a collection in use without files is like one that never existed. Afterwards, nobody must take it for one that is missing. But if
// there is something in its place, a volume can be away, and only the owner can know that.
func TestPromoteWithAbsentCollections(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	absent := []string{"Kept and moved", "Missing and moved", "Moved"}
	elsewhere := t.TempDir()
	for _, name := range append([]string{"Volume", "Link", "Orders"}, absent...) {
		store(t, replica, newDocument(name, "apple", "1"))
	}
	if err := replica.Keep("Kept and moved"); err != nil {
		t.Fatal(err)
	}
	noteMissing(t, replica, "Missing and moved", true)
	noteMissing(t, replica, "Orders", true)
	takeOver(t, replica, markOf(opendivdb.MarkDeleted))
	takeOver(t, replica, markOf(opendivdb.MarkLive))
	closeNow(t, replica)
	for _, name := range append([]string{"Volume", "Link"}, absent...) {
		if err := os.Rename(filepath.Join(config.Path, name), filepath.Join(elsewhere, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(os.Mkdir(filepath.Join(config.Path, "Volume"), 0o755), os.Symlink("nowhere", filepath.Join(config.Path, "Link"))); err != nil {
		t.Fatal(err)
	}
	promotion, err := opendivdb.Promote(config.Path)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	// The other lists say that the database has documents, so nothing that is not here can be in them.
	want := opendivdb.Promotion{NotHere: append([]string{"Fruits"}, absent...), Missing: []string{"Orders"}, Kept: []string{}}
	if !reflect.DeepEqual(promotion, want) {
		t.Errorf("Promote returned %+v, want %+v", promotion, want)
	}
	if err := os.Rename(filepath.Join(elsewhere, "Moved"), filepath.Join(config.Path, "Moved")); err != nil {
		t.Fatal(err)
	}
	database := open(t, config)
	expectMissingCollection(t, database, "Link")
	expectMissingCollection(t, database, "Volume")
	read(t, database.Collection("Moved"), "apple")
	for _, name := range promotion.NotHere {
		write(t, database.Collection(name), "new", 1)
	}
}

// The first attempt took the collection out of the list already.
func TestPromoteAgainAfterInterruption(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	store(t, replica, newDocument("Fruits", "apple", "1"))
	if err := replica.Keep("Fruits"); err != nil {
		t.Fatal(err)
	}
	closeNow(t, replica)
	if err := os.RemoveAll(filepath.Join(config.Path, "Fruits")); err != nil {
		t.Fatal(err)
	}
	locked, err := folder.Lock(disk.System{}, config.Path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := locked.ForgetAbsent(nil); err != nil {
		t.Fatal(err)
	}
	closeNow(t, locked)
	promotion, err := opendivdb.Promote(config.Path)
	if err != nil || !slices.Equal(promotion.NotHere, []string{"Fruits"}) || len(promotion.Kept) != 0 {
		t.Errorf("Promote returned %+v, %v, want that only Fruits is not here", promotion, err)
	}
}

// Whoever promotes a replica must learn what it has, so nothing changes if nobody can tell.
func TestPromoteWithUnreadableList(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	closeNow(t, openReplica(t, config))
	for _, name := range register.FileNames {
		writeFile(t, "damaged", config.Path, name)
	}
	if promotion, err := opendivdb.Promote(config.Path); err == nil {
		t.Errorf("Promote returned %+v", promotion)
	}
	for _, name := range register.FileNames {
		if err := os.Remove(filepath.Join(config.Path, name)); err != nil {
			t.Error(err)
		}
	}
	closeNow(t, openReplica(t, config))
}

// lockingDisk lets nobody open a folder again after it was listed. Files can still be replaced in it.
type lockingDisk struct {
	disk.System
	folder string
}

func (d lockingDisk) Entries(path string) ([]disk.Entry, error) {
	entries, err := d.System.Entries(path)
	if path == d.folder {
		err = errors.Join(err, os.Chmod(path, 0o300))
	}
	return entries, err
}

// If the folder is an ordinary database already, whoever promoted it must learn what it has, whatever went wrong after that.
func TestPromotionWithError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read and write everywhere")
	}
	config := opendivdb.Config{Path: t.TempDir()}
	replica := openReplica(t, config)
	store(t, replica, newDocument("Fruits", "apple", "1"))
	if err := replica.Keep("Fruits"); err != nil {
		t.Fatal(err)
	}
	closeNow(t, replica)
	promotion, err := opendivdb.PromoteOnDisk(lockingDisk{folder: config.Path}, config.Path) // Nobody can flush the new identity file.
	if err := os.Chmod(config.Path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err == nil || !slices.Equal(promotion.Kept, []string{"Fruits"}) {
		t.Errorf("Promote returned %+v, %v", promotion, err)
	}
	open(t, config)
}

func TestMissingCollectionHasItsError(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	create(t, config)
	if err := os.RemoveAll(filepath.Join(config.Path, "Fruits")); err != nil {
		t.Fatal(err)
	}
	fruits := open(t, config).Collection("Fruits")
	if err := fruits.Check(); !errors.Is(err, opendivdb.ErrCollectionMissing) || !errors.Is(err, opendivdb.ErrUnavailable) {
		t.Errorf("Check returned %v, want ErrCollectionMissing and ErrUnavailable", err)
	}
}
