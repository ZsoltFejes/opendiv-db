package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

const setAsideSuffix = ".data.damaged"

// damagesOf returns what a user learns about damaged parts of the collection.
func damagesOf(t testing.TB, s *shelf.Shelf) (damages []*shelf.DamageError) {
	t.Helper()
	for _, err := range s.After(0, "") {
		var damage *shelf.DamageError
		switch {
		case err == nil:
		case !errors.As(err, &damage):
			t.Fatal(err)
		case damage.ID == "":
			damages = append(damages, damage)
		}
	}
	return damages
}

// onlyDamageOf returns the damage of a collection with one damaged part.
func onlyDamageOf(t testing.TB, s *shelf.Shelf) *shelf.DamageError {
	t.Helper()
	damages := damagesOf(t, s)
	if len(damages) != 1 {
		t.Fatalf("there are the damages %v, want one", damages)
	}
	return damages[0]
}

func store(t testing.TB, s *shelf.Shelf, id, data string) {
	t.Helper()
	_, err := s.Store(shelf.Document{ID: id, Time: time.Unix(1, 0), Data: []byte(data)})
	check(t, err)
}

func TestSettle(t *testing.T) {
	for name, end := range map[string]func(t *testing.T, d *simulated.Disk, s *shelf.Shelf){
		"goes on":       func(*testing.T, *simulated.Disk, *shelf.Shelf) {},
		"closed":        func(t *testing.T, _ *simulated.Disk, s *shelf.Shelf) { check(t, s.Close()) },
		"killed":        func(_ *testing.T, d *simulated.Disk, _ *shelf.Shelf) { d.Restart() },
		"power failure": func(_ *testing.T, d *simulated.Disk, _ *shelf.Shelf) { d.FailPower() },
	} {
		t.Run(name, func(t *testing.T) {
			d := damaged(t)
			path := files(t, d, ".data")[0]
			before := d.Content(path)
			s := open(t, d, plain())
			damage := onlyDamageOf(t, s)
			store(t, s, "old", "2")
			check(t, s.Delete("new"))
			check(t, s.Settle(damage))
			end(t, d, s)
			if name != "goes on" {
				s = open(t, d, plain())
			}
			expectStates(t, s, map[string]string{"old": "2", "older": "missing", "new": "missing", "other": "missing"})
			expect(t, s, map[string]string{"old": "2"})
			if after := d.Content(path + ".damaged"); !bytes.Equal(after, before) || d.Content(path) != nil {
				t.Errorf("the files are %v, want the damaged one with another name", files(t, d, ""))
			}
			if numbers := s.DamagedFiles(); len(numbers) > 0 {
				t.Errorf("the files %v still count as damaged", numbers)
			}
		})
	}
}

// What the collection still has to know about deletions while a part is damaged must not come up as documents later.
func TestDeletionsAfterSettle(t *testing.T) {
	d := damaged(t)
	s := open(t, d, cleaning())
	damage := onlyDamageOf(t, s)
	for number := range 20 {
		id := fmt.Sprint(number)
		write(t, s, id, "1")
		check(t, s.Delete(id))
	}
	check(t, s.Settle(damage))
	want := map[string]string{"new": "1"}
	expect(t, s, want)
	write(t, s, "0", "2")
	check(t, s.Delete("0"))
	check(t, s.Maintain())
	expect(t, s, want)
	check(t, s.Close())
	expect(t, open(t, d, cleaning()), want)
}

// halves returns a collection in which two data files follow a damaged one, with a document of each and the damage before that.
func halves(t *testing.T) (d *simulated.Disk, s *shelf.Shelf, before *shelf.DamageError, ids [2]string) {
	t.Helper()
	d = damaged(t)
	s = open(t, d, splitting())
	before = onlyDamageOf(t, s)
	first, second := part.Part{}.Halves()
	for index, half := range []part.Part{first, second} {
		all := idsIn(half, 4)
		ids[index] = all[0]
		for _, id := range all {
			store(t, s, id, "1")
		}
	}
	check(t, s.Maintain())
	if after := damagesOf(t, s); len(after) != 2 {
		t.Fatalf("there are the damages %v, want one for each half", after)
	}
	return d, s, before, ids
}

func TestSettleAfterSplit(t *testing.T) {
	d, s, damage, ids := halves(t)
	check(t, s.Settle(damage))
	for range 2 {
		expectStates(t, s, map[string]string{ids[0]: "1", ids[1]: "1", "other": "missing", "old": "missing"})
		if damages := damagesOf(t, s); len(damages) > 0 {
			t.Errorf("there are still the damages %v", damages)
		}
		d.FailPower()
		s = open(t, d, splitting())
	}
	if all := files(t, d, setAsideSuffix); len(all) != 1 {
		t.Errorf("the files %v were set aside, want one", all)
	}
}

// The damaged file keeps its name as long as another part needs it.
func TestSettleOneHalf(t *testing.T) {
	d, s, _, _ := halves(t)
	damages := damagesOf(t, s)
	check(t, s.Settle(damages[0]))
	for range 2 {
		if left := damagesOf(t, s); len(left) != 1 || left[0].First != damages[1].First || !slices.Equal(left[0].Files, damages[1].Files) {
			t.Errorf("there are the damages %v, want only %v", left, damages[1])
		}
		if all := files(t, d, setAsideSuffix); len(all) > 0 {
			t.Errorf("the files %v were set aside", all)
		}
		d.FailPower()
		s = open(t, d, splitting())
	}
	check(t, s.Settle(damages[1]))
	if left, all := damagesOf(t, s), files(t, d, setAsideSuffix); len(left) > 0 || len(all) != 1 {
		t.Errorf("there are the damages %v, and the files %v were set aside, want one", left, all)
	}
}

// What was stored after the first damage was in the file that is damaged now, so nobody knows any more that everything is there.
func TestLaterDamageIsNotSettled(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	damage := onlyDamageOf(t, s)
	store(t, s, "old", "2")
	check(t, s.Close()) // The next journal does not have it.
	damageRecord(t, d, files(t, d, ".data")[1], 0)
	s = open(t, d, plain())
	later := onlyDamageOf(t, s)
	before := d.Operations()
	var left *shelf.DamageError
	if err := s.Settle(damage); !errors.As(err, &left) || !slices.Equal(left.Files, later.Files) || len(left.Files) != 2 {
		t.Errorf("Settle returned %v, want the damage of both files", err)
	}
	if after := d.Operations(); after != before {
		t.Errorf("the disk was changed %d times", after-before)
	}
	expectStates(t, s, map[string]string{"old": "unreadable", "other": "unreadable"})
	check(t, s.Settle(later))
	if all := files(t, d, setAsideSuffix); len(all) != 2 {
		t.Errorf("the files %v were set aside, want both", all)
	}
	expectStates(t, s, map[string]string{"old": "missing", "other": "missing"})
}

// Settle reads the file that it copies, and can be the first to find out that this one is damaged too.
func TestSettleFindsDamage(t *testing.T) {
	d := damaged(t)
	settings := plain()
	settings.Budget = shelf.NewBudget(1, 1) // The index is always read again.
	s := open(t, d, settings)
	damage := onlyDamageOf(t, s)
	check(t, s.Close())
	s = open(t, d, settings)
	damageRecord(t, d, files(t, d, ".data")[1], 0)
	var left *shelf.DamageError
	if err := s.Settle(damage); !errors.As(err, &left) || len(left.Files) != 2 {
		t.Errorf("Settle returned %v, want the damage of both files", err)
	}
	expectStates(t, s, map[string]string{"new": "unreadable", "other": "unreadable"})
	d.FailPower()
	expectStates(t, open(t, d, plain()), map[string]string{"new": "unreadable", "other": "unreadable"})
}

// Without space, no other file can take the place of the damaged one. It can be readable for a moment later and damaged again, so what is
// stored meanwhile can get lost in it.
func TestDamageWithoutFollowerIsNotSettled(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	d.SetSpace(0)
	damage := onlyDamageOf(t, s)
	if err := s.Settle(damage); !errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Settle returned %v while there is no space, want ErrUnreadable", err)
	}
	d.SetSpace(-1)
	store(t, s, "old", "2") // Now another file follows.
	if err := s.Settle(damage); !errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Settle returned %v for a damage from before the other file, want ErrUnreadable", err)
	}
	expectStates(t, s, map[string]string{"old": "2", "older": "unreadable"})
	check(t, s.Settle(onlyDamageOf(t, s)))
	expectStates(t, s, map[string]string{"old": "2", "older": "missing"})
}

func TestSettleNeedsSpace(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	damage := onlyDamageOf(t, s)
	store(t, s, "old", "2")
	d.SetSpace(0)
	if err := s.Settle(damage); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Settle returned %v, want ENOSPC", err)
	}
	expectStates(t, s, map[string]string{"old": "2", "older": "unreadable"})
	d.SetSpace(-1)
	check(t, s.Settle(damage))
	expectStates(t, s, map[string]string{"old": "2", "older": "missing"})
}

// The damage was that the file is gone.
func TestSettleWithoutDamagedFile(t *testing.T) {
	d := damaged(t)
	d.SetContent(files(t, d, ".data")[0], nil)
	s := open(t, d, plain())
	check(t, s.Settle(onlyDamageOf(t, s)))
	expectStates(t, s, map[string]string{"new": "1", "old": "missing"})
	if all := files(t, d, setAsideSuffix); len(all) > 0 {
		t.Errorf("the files %v were set aside", all)
	}
}

func TestSettleWithNothingToDo(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	damage := onlyDamageOf(t, s)
	check(t, s.Settle(damage))
	before := d.Operations()
	check(t, s.Settle(damage))
	// Writing the document again repairs this.
	check(t, s.Settle(&shelf.DamageError{ID: "old"}))
	if after := d.Operations(); after != before {
		t.Errorf("the disk was changed %d times", after-before)
	}
	check(t, s.Close())
	if err := s.Settle(damage); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("after Close, Settle returned %v, want ErrClosed", err)
	}
}

// After a failed flush, nobody knows whether what was stored is on the drive.
func TestNothingIsSettledAfterFailedFlush(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	damage := onlyDamageOf(t, s)
	store(t, s, "old", "2")
	failFlush(t, d, s)
	before := d.Operations()
	if err := s.Settle(damage); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Settle returned %v, want ErrUnavailable", err)
	}
	if after := d.Operations(); after != before {
		t.Errorf("the disk was changed %d times", after-before)
	}
}

// The program or the power stops at each operation. Then a part is either settled, with everything that was stored, or still damaged. What was
// in the damaged file never comes back.
func TestInterruptedSettle(t *testing.T) {
	t.Parallel()
	stored := map[string]string{"old": "2", "older": "missing", "new": "missing"}
	// settleAt returns the disk of a program that ended after a number of operations of Settle.
	settleAt := func(t *testing.T, seed uint64, operation int) (d *simulated.Disk, isComplete bool) {
		d = damaged(t).Clone(rand.New(rand.NewPCG(seed, 7)))
		s := open(t, d, splitting())
		damage := onlyDamageOf(t, s)
		store(t, s, "old", "2")
		check(t, s.Delete("new"))
		for number := range 5 {
			store(t, s, fmt.Sprint(number), "1")
		}
		check(t, s.Maintain())
		if len(s.DamagedFiles()) != 2 {
			t.Fatalf("%d files follow the damaged one, want 2", len(s.DamagedFiles()))
		}
		d.StopAfter(operation)
		err := s.Settle(damage)
		if err != nil && !errors.Is(err, simulated.ErrStopped) {
			t.Fatalf("interrupted at operation %d, Settle returned %v", operation, err)
		}
		return d, err == nil
	}
	for name, interrupt := range map[string]func(d *simulated.Disk){"killed": (*simulated.Disk).Restart, "power failure": (*simulated.Disk).FailPower} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			partly, renamedFirst := 0, 0
			for seed := range uint64(20) {
				isComplete := false
				for operation := 0; !isComplete; operation++ {
					var d *simulated.Disk
					d, isComplete = settleAt(t, seed, operation)
					interrupt(d)
					s := open(t, d, splitting())
					left := damagesOf(t, s)
					isDamaged := func(id string) bool {
						return slices.ContainsFunc(left, func(one *shelf.DamageError) bool { return one.First <= part.Hash(id) && part.Hash(id) <= one.Last })
					}
					for id, want := range stored {
						got := state(t, s, id)
						if got != want && !(isDamaged(id) && got == "unreadable") {
							t.Errorf("seed %d, interrupted at operation %d: document %s is %s, want %s", seed, operation, id, got, want)
						}
					}
					if isComplete && len(left) > 0 {
						t.Errorf("seed %d: the damages %v came back", seed, left)
					}
					isRenamed := len(files(t, d, setAsideSuffix)) > 0
					switch {
					case len(left) == 0 && !isRenamed:
						t.Errorf("seed %d, interrupted at operation %d: the damaged file is in no list and has its name", seed, operation)
					case len(left) == 1:
						partly++
						if isRenamed {
							renamedFirst++
						}
					}
					for _, damage := range left {
						for id, want := range stored {
							if want != "missing" {
								store(t, s, id, want)
							} else if err := s.Delete(id); err != nil && !errors.Is(err, shelf.ErrNotFound) {
								t.Fatal(err)
							}
						}
						check(t, s.Settle(damage))
					}
					check(t, s.Close())
					s = open(t, d, splitting())
					expectStates(t, s, stored)
					expectStates(t, s, map[string]string{"other": "missing"})
				}
			}
			if partly == 0 || renamedFirst == 0 {
				t.Errorf("one half was settled alone %d times, and the file was renamed before the last half %d times, want both", partly, renamedFirst)
			}
		})
	}
}

// The damaged file keeps its name until everything that was stored since is on the drive.
func TestStoredDocumentsAreFlushedBeforeRenaming(t *testing.T) {
	renamedFirst := 0
	for seed := range uint64(20) {
		isComplete := false
		for operation := 0; !isComplete; operation++ {
			d := damaged(t).Clone(rand.New(rand.NewPCG(seed, 7)))
			s := open(t, d, plain())
			damage := onlyDamageOf(t, s)
			store(t, s, "old", "2")
			d.StopAfter(operation)
			err := s.Settle(damage)
			if err != nil && !errors.Is(err, simulated.ErrStopped) {
				t.Fatalf("interrupted at operation %d, Settle returned %v", operation, err)
			}
			isComplete = err == nil
			d.FailPower()
			if len(files(t, d, setAsideSuffix)) == 0 {
				continue
			}
			s = open(t, d, plain())
			if len(damagesOf(t, s)) > 0 {
				renamedFirst++
			}
			if got := state(t, s, "old"); got != "2" {
				t.Errorf("seed %d, interrupted at operation %d: the damaged file has its other name, and the document is %s, want 2", seed, operation, got)
			}
		}
	}
	if renamedFirst == 0 {
		t.Error("the power never failed between the new name and the end of the damage")
	}
}

// Somebody put a damaged file back in its place, and it is set aside again. Both files can have the last copy of something.
func TestFileAsideIsNeverReplaced(t *testing.T) {
	isComplete := false
	for operation := 0; !isComplete; operation++ {
		for name, interrupt := range map[string]func(d *simulated.Disk){"killed": (*simulated.Disk).Restart, "power failure": (*simulated.Disk).FailPower} {
			d := damaged(t)
			path := files(t, d, ".data")[0]
			before := d.Content(path)
			d.SetContent(path+".damaged", []byte("a last copy"))
			s := open(t, d, plain())
			damage := onlyDamageOf(t, s)
			d.StopAfter(operation)
			err := s.Settle(damage)
			if err != nil && !errors.Is(err, simulated.ErrStopped) {
				t.Fatal(err)
			}
			isComplete = err == nil
			interrupt(d)
			s = open(t, d, plain())
			for _, left := range damagesOf(t, s) {
				check(t, s.Settle(left))
			}
			if first, second := d.Content(path+".damaged"), d.Content(path+".2.damaged"); string(first) != "a last copy" || !bytes.Equal(second, before) {
				t.Errorf("%s at operation %d: the files are %v, want both with their content", name, operation, files(t, d, ""))
			}
		}
	}
}

// Others write, read and split the same part meanwhile.
func TestSettleWhileOthersWork(t *testing.T) {
	d := damaged(t)
	s := open(t, d, splitting())
	damage := onlyDamageOf(t, s)
	const users, documents = 4, 25
	var group sync.WaitGroup
	for user := range users {
		group.Go(func() {
			for number := range documents {
				id := fmt.Sprint(user, " ", number)
				write(t, s, id, "1")
				if got := state(t, s, id); got != "1" {
					t.Errorf("document %s is %s right after writing it", id, got)
				}
				if number%5 == 0 {
					check(t, s.Delete(id))
				}
			}
		})
	}
	group.Go(func() {
		for range 20 {
			check(t, s.Maintain())
		}
	})
	group.Go(func() { check(t, s.Settle(damage)) })
	group.Wait()
	check(t, s.Settle(damage)) // Nothing is left to do, whatever was split meanwhile.
	want := map[string]string{"new": "1"}
	for user := range users {
		for number := range documents {
			if number%5 != 0 {
				want[fmt.Sprint(user, " ", number)] = "1"
			}
		}
	}
	expect(t, s, want)
	d.FailPower()
	s = open(t, d, splitting())
	if damages := damagesOf(t, s); len(damages) > 0 {
		t.Errorf("the damages %v came back", damages)
	}
}

// Another collection has taken the place of this one, with files of the same names.
func TestSettleInAnotherFolder(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	damage := onlyDamageOf(t, s)
	check(t, d.Rename(folder, "db/Old"))
	check(t, d.CreateFolder(folder))
	write(t, open(t, d, plain()), "old", "of another collection")
	before := allFiles(t, d)
	if err := s.Settle(damage); err == nil {
		t.Error("Settle returned no error")
	}
	if after := allFiles(t, d); !maps.Equal(after, before) {
		t.Errorf("the other folder has the files %q now, want %q", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
	}
}

// A file that was set aside is not needed any more, but its number is never used again as long as it is there.
func TestNumberOfSettledFileStaysUsed(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	check(t, s.Settle(onlyDamageOf(t, s)))
	aside := files(t, d, setAsideSuffix)[0]
	check(t, s.Close())
	for _, path := range files(t, d, "") {
		if path != aside {
			d.SetContent(path, nil)
		}
	}
	open(t, d, plain())
	if path := strings.TrimSuffix(aside, ".damaged"); d.Content(path) != nil {
		t.Errorf("there is a new file %s", path)
	}
	if want := folder + "/" + datafile.Name(1) + ".damaged"; aside != want {
		t.Errorf("the file %s was set aside, want %s", aside, want)
	}
}
