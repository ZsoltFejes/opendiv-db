package replication

import (
	"slices"
	"strconv"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func fruits(ids ...string) []opendivdb.DocumentName {
	var names []opendivdb.DocumentName
	for _, id := range ids {
		names = append(names, opendivdb.DocumentName{Collection: "Fruits", ID: id})
	}
	return names
}

func TestChangeLog(t *testing.T) {
	changes := newChangeLog(3)
	expect := func(number uint64, limit int, want []opendivdb.DocumentName, wantNumbers []uint64, wantMore bool) {
		t.Helper()
		found, more, known := changes.after(number, limit)
		var got []opendivdb.DocumentName
		var numbers []uint64
		for _, change := range found {
			got, numbers = append(got, change.DocumentName), append(numbers, change.number)
		}
		if !known || !slices.Equal(got, want) || !slices.Equal(numbers, wantNumbers) || more != wantMore {
			t.Errorf("after(%d, %d) returned %v, more %t, known %t; want %v with %v, %t", number, limit, found, more, known, want, wantNumbers, wantMore)
		}
	}
	expectUnknown := func(number uint64) {
		t.Helper()
		if found, _, known := changes.after(number, 10); known {
			t.Errorf("after(%d) is known and returned %v", number, found)
		}
	}
	expect(0, 10, nil, nil, false)
	expectUnknown(1)

	changes.add(fruits("apple", "pear"))
	expect(0, 10, fruits("apple", "pear"), []uint64{1, 2}, false)
	expect(1, 10, fruits("pear"), []uint64{2}, false)
	expect(2, 10, nil, nil, false)
	expect(0, 1, fruits("apple"), []uint64{1}, true)
	expect(0, 2, fruits("apple", "pear"), []uint64{1, 2}, false)
	expectUnknown(3)

	changes.add(fruits("apple"))
	expect(0, 10, fruits("pear", "apple"), []uint64{2, 3}, false)
	expect(2, 10, fruits("apple"), []uint64{3}, false)

	changes.add(fruits("cherry", "plum")) // The pear, number 2, is forgotten.
	expectUnknown(0)
	expectUnknown(1)
	expect(2, 10, fruits("apple", "cherry", "plum"), []uint64{3, 4, 5}, false)
	expect(2, 2, fruits("apple", "cherry"), []uint64{3, 4}, true)
	plumInHerbs := []opendivdb.DocumentName{{Collection: "Herbs", ID: "plum"}}
	changes.add(plumInHerbs)
	expect(5, 10, plumInHerbs, []uint64{6}, false)
	expect(3, 10, append(fruits("cherry", "plum"), plumInHerbs...), []uint64{4, 5, 6}, false)
	if latest := changes.latest(); latest != 6 {
		t.Errorf("latest returned %d, want 6", latest)
	}
	changes.add(plumInHerbs)
	expect(5, 10, plumInHerbs, []uint64{7}, false)
}

// Nobody knows what is in a collection that arrived, so no number from before says what a backup has.
func TestChangeLogForgetsWhenCollectionArrives(t *testing.T) {
	changes := newChangeLog(10)
	changes.add(fruits("apple", "pear"))
	_, release := changes.hold()
	changes.add(append(fruits("plum"), opendivdb.DocumentName{Collection: "Herbs"}))
	release()
	for number := range changes.latest() {
		if found, _, known := changes.after(number, 10); known {
			t.Errorf("after(%d) is known and returned %v", number, found)
		}
	}
	arrived := changes.latest()
	if found, more, known := changes.after(arrived, 10); !known || more || len(found) != 0 {
		t.Errorf("after the arrival, there is %v, more %t, known %t", found, more, known)
	}
	changes.add(fruits("apple"))
	if found, _, known := changes.after(arrived, 10); !known || len(found) != 1 || found[0].ID != "apple" {
		t.Errorf("after a later change, there is %v, known %t", found, known)
	}
}

func TestChangeLogTellsAboutChanges(t *testing.T) {
	changes := newChangeLog(10)
	changed := changes.changed()
	select {
	case <-changed:
		t.Error("changed before anything was added")
	default:
	}
	changes.add(nil)
	select {
	case <-changed:
		t.Error("changed although nothing was added")
	default:
	}
	changes.add(fruits("apple"))
	select {
	case <-changed:
	default:
		t.Error("not changed after something was added")
	}
	select {
	case <-changes.changed():
		t.Error("the next change was announced too early")
	default:
	}
}

func TestChangeLogStaysSmall(t *testing.T) {
	changes := newChangeLog(100)
	for number := range 1000 {
		changes.add(fruits(strconv.Itoa(number), "the same"))
	}
	if changes.changes.Len() != 100 || len(changes.places) != 100 {
		t.Errorf("the log has %d changes and %d places, want 100", changes.changes.Len(), len(changes.places))
	}
}

// While somebody waits for a backup, a document that changes again must not move away from the numbers that the backup still
// has to reach, or the backup could reach them without it.
func TestChangeLogHolds(t *testing.T) {
	changes := newChangeLog(10)
	expect := func(when string, want ...string) {
		t.Helper()
		found, _, _ := changes.after(0, 10)
		var got []string
		for _, change := range found {
			got = append(got, strconv.FormatUint(change.number, 10)+" "+change.ID)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s, the log has %q, want %q", when, got, want)
		}
	}
	changes.add(fruits("apple", "pear"))
	first, releaseFirst := changes.hold()
	changes.add(fruits("cherry", "apple"))
	second, releaseSecond := changes.hold()
	if first != 2 || second != 4 {
		t.Errorf("hold returned %d and %d, want 2 and 4", first, second)
	}
	changes.add(fruits("apple"))
	expect("while two wait", "1 apple", "2 pear", "3 cherry", "4 apple", "5 apple")
	changes.add(fruits("plum"))
	changes.add(fruits("plum"))
	expect("after a change that nobody waits for", "1 apple", "2 pear", "3 cherry", "4 apple", "5 apple", "7 plum")
	releaseFirst()
	expect("while one waits", "1 apple", "2 pear", "3 cherry", "4 apple", "5 apple", "7 plum")
	releaseSecond()
	expect("when nobody waits any more", "2 pear", "3 cherry", "5 apple", "7 plum")
	changes.add(fruits("pear"))
	expect("after another change", "3 cherry", "5 apple", "7 plum", "8 pear")
}

func TestChangeLogForgetsWhatItHolds(t *testing.T) {
	changes := newChangeLog(3)
	changes.add(fruits("apple", "pear"))
	_, release := changes.hold()
	for range 5 {
		changes.add(fruits("apple", "pear"))
	}
	if changes.changes.Len() != 3 || len(changes.places) != 2 {
		t.Errorf("the log has %d changes and %d places, want 3 and 2", changes.changes.Len(), len(changes.places))
	}
	release()
	found, _, known := changes.after(10, 10)
	if !known || len(found) != 2 {
		t.Errorf("after(10) returned %v, known %t, want both fruits", found, known)
	}
}
