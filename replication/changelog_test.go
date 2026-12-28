package replication

import (
	"slices"
	"strconv"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func fruits(ids ...string) []opendivdb.Change {
	var changes []opendivdb.Change
	for _, id := range ids {
		changes = append(changes, opendivdb.Change{DocumentName: opendivdb.DocumentName{Collection: "Fruits", ID: id}})
	}
	return changes
}

func TestChangeLog(t *testing.T) {
	changes := newChangeLog(3)
	expect := func(number uint64, limit int, want []opendivdb.Change, wantNumbers []uint64, wantMore bool) {
		t.Helper()
		found, more, known := changes.after(number, limit)
		var got []opendivdb.Change
		var numbers []uint64
		for _, change := range found {
			got, numbers = append(got, change.Change), append(numbers, change.number)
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
	plumInHerbs := []opendivdb.Change{{DocumentName: opendivdb.DocumentName{Collection: "Herbs", ID: "plum"}, Deleted: true}}
	changes.add(plumInHerbs)
	expect(5, 10, plumInHerbs, []uint64{6}, false)
	expect(3, 10, append(fruits("cherry", "plum"), plumInHerbs...), []uint64{4, 5, 6}, false)
	if latest := changes.latest(); latest != 6 {
		t.Errorf("latest returned %d, want 6", latest)
	}
	plumInHerbs[0].Deleted = false // It was written again.
	changes.add(plumInHerbs)
	expect(5, 10, plumInHerbs, []uint64{7}, false)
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
