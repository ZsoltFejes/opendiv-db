package register_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

const folder = "db"

var deletedAt = time.Date(2020, time.February, 29, 12, 30, 15, 123456789, time.UTC)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newDisk(t testing.TB, seed uint64) *simulated.Disk {
	t.Helper()
	d := simulated.New(rand.New(rand.NewPCG(seed, 1)))
	check(t, d.CreateFolder(folder))
	check(t, d.FlushFolder("."))
	return d
}

func load(t testing.TB, d disk.Disk) *register.Register {
	t.Helper()
	loaded, err := register.Load(d, folder)
	check(t, err)
	return loaded
}

func set(t testing.TB, r *register.Register, name string, entry register.Entry) {
	t.Helper()
	check(t, r.Change(func(entries map[string]register.Entry) { entries[name] = entry }))
}

func expectEntries(t testing.TB, when string, r *register.Register, want map[string]register.Entry) {
	t.Helper()
	if got := r.Entries(); !maps.Equal(got, want) {
		t.Fatalf("%s, the entries are %v, want %v", when, got, want)
	}
}

func path(copyNumber int) string { return folder + "/" + register.FileNames[copyNumber] }

// setCopies puts these contents on the drive. Without content, there is no file.
func setCopies(d *simulated.Disk, contents [2][]byte) {
	for number, content := range contents {
		d.SetContent(path(number), content)
	}
}

func copies(d *simulated.Disk) [2][]byte { return [2][]byte{d.Content(path(0)), d.Content(path(1))} }

func filesIn(t testing.TB, d *simulated.Disk) []string {
	t.Helper()
	entries, err := d.Entries(folder)
	check(t, err)
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	return names
}

func TestEntriesAreThereAgain(t *testing.T) {
	d := newDisk(t, 1)
	list := load(t, d)
	expectEntries(t, "without a file", list, map[string]register.Entry{})
	if names := filesIn(t, d); len(names) != 0 {
		t.Errorf("loading created %q", names)
	}
	want := map[string]register.Entry{
		"Fruits":                         {State: register.Live, ID: [16]byte{0, 1, 0xab, 15: 0xff}},
		"Pêar <&> \u2028 \"\\ 果":         {State: register.Deleted, DeletedAt: deletedAt, Passed: 25*time.Hour + 1},
		strings.Repeat("a long name", 9): {State: register.Removing, DeletedAt: deletedAt, Passed: 90 * 24 * time.Hour, ID: [16]byte{1}},
		"Old":                            {State: register.Gone, DeletedAt: deletedAt},
		"Empty":                          {State: register.Deleted, DeletedAt: deletedAt, IsCounted: true},
		"Counted":                        {State: register.Deleted, DeletedAt: deletedAt, Documents: 7, IsCounted: true},
		"Away":                           {State: register.Deleted, DeletedAt: deletedAt, IsAbsent: true},
		"Begun":                          {State: register.Live, IsNew: true},
	}
	for name, entry := range want {
		set(t, list, name, entry)
	}
	for _, when := range []string{"after the changes", "after loading", "after loading again"} {
		expectEntries(t, when, list, want)
		if entry := list.Entry("Old"); entry != want["Old"] {
			t.Errorf("%s, Entry returned %v", when, entry)
		}
		if entry := list.Entry("Unknown"); entry != (register.Entry{}) {
			t.Errorf("%s, an unknown name has %v", when, entry)
		}
		if contents := copies(d); len(contents[0]) == 0 || !bytes.Equal(contents[0], contents[1]) {
			t.Errorf("%s, the copies are %q and %q", when, contents[0], contents[1])
		}
		check(t, list.Close())
		d.Restart()
		list = load(t, d)
	}
	if names := filesIn(t, d); len(names) != 2 {
		t.Errorf("the folder has %q, want the two copies", names)
	}
}

// Every program of this version must find what another one wrote, so neither the order of the fields nor anything else may change.
func TestBytesOfTheFile(t *testing.T) {
	const file = "ODIVDBL\x04\x01\x00\x00\x00\x00\x00\x00\x00" +
		"\xda\x80\x8f\x69\x35\xaf\x8b\x0b\x47\x82\x33\x5c\xe5\x7a\x3e\xff" +
		"\x6c\x82\x5b\x91\x86\xcc\x74\xe8\x20\xd9\xcb\x0c\xed\xe6\x4b\xa9" +
		`[{"Name":"Away","State":"deleted","DeletedAt":"2020-02-29T12:30:15.123456789Z","IsAbsent":true},` +
		`{"Name":"Begun","State":"live","IsNew":true},` +
		`{"Name":"Empty","State":"deleted","DeletedAt":"2020-02-29T12:30:15.123456789Z","Passed":5400000000000,"ID":"0001ab000000000000000000000000ff","Documents":0},` +
		`{"Name":"Fruits","State":"live","ID":"00000000000000000000000000000001"},` +
		`{"Name":"Gone","State":"gone","DeletedAt":"2020-02-29T12:30:15.123456789Z"},` +
		`{"Name":"Removing","State":"removing","DeletedAt":"2020-02-29T12:30:15.123456789Z","Passed":1,"ID":"02000000000000000000000000000000","Documents":7}]`
	want := map[string]register.Entry{
		"Away":     {State: register.Deleted, DeletedAt: deletedAt, IsAbsent: true},
		"Begun":    {State: register.Live, IsNew: true},
		"Empty":    {State: register.Deleted, DeletedAt: deletedAt, Passed: 90 * time.Minute, ID: [16]byte{0, 1, 0xab, 15: 0xff}, IsCounted: true},
		"Fruits":   {State: register.Live, ID: [16]byte{15: 1}},
		"Gone":     {State: register.Gone, DeletedAt: deletedAt},
		"Removing": {State: register.Removing, DeletedAt: deletedAt, Passed: 1, ID: [16]byte{2}, Documents: 7, IsCounted: true},
	}
	d := newDisk(t, 1)
	check(t, register.Create(d, folder, want))
	expectCopies(t, d, [2][]byte{[]byte(file), []byte(file)})
	d = newDisk(t, 1)
	setCopies(d, [2][]byte{[]byte(file), []byte(file)})
	expectEntries(t, "with these bytes", load(t, d), want)
}

// Whoever loads an empty list must be able to tell it from one that is lost.
func TestIsThere(t *testing.T) {
	d := newDisk(t, 1)
	if load(t, d).IsThere() {
		t.Error("without a file, there is a list")
	}
	check(t, register.Create(d, folder, nil))
	for _, content := range [][]byte{d.Content(path(0)), []byte("damaged"), nil} {
		d.SetContent(path(0), content)
		if !load(t, d).IsThere() {
			t.Errorf("with %q in the first copy and an empty list in the second one, there is no list", content)
		}
	}
}

// What somebody does with the entries of one moment must not change the list.
func TestEntriesAreACopy(t *testing.T) {
	list := load(t, newDisk(t, 1))
	set(t, list, "Fruits", register.Entry{State: register.Live})
	clear(list.Entries())
	var kept map[string]register.Entry
	check(t, list.Change(func(entries map[string]register.Entry) { kept = entries }))
	clear(kept)
	expectEntries(t, "after changing copies", list, map[string]register.Entry{"Fruits": {State: register.Live}})
}

func TestNothingIsWrittenWithoutAChange(t *testing.T) {
	d := newDisk(t, 1)
	list := load(t, d)
	check(t, list.Change(func(map[string]register.Entry) {}))
	if names := filesIn(t, d); len(names) != 0 {
		t.Errorf("a change of nothing created %q", names)
	}
	set(t, list, "Fruits", register.Entry{State: register.Live})
	before := d.Operations()
	set(t, list, "Fruits", register.Entry{State: register.Live})
	check(t, list.Close())
	if count := d.Operations() - before; count != 0 {
		t.Errorf("a change of nothing needed %d operations", count)
	}
}

// Whoever only reads can do so while somebody else has the list, and repairs nothing.
func TestRead(t *testing.T) {
	d := newDisk(t, 1)
	if entries, isThere, err := register.Read(d, folder); err != nil || isThere || len(entries) != 0 {
		t.Errorf("without a list, Read returned %v, %t, %v", entries, isThere, err)
	}
	want := register.Entry{State: register.Gone, DeletedAt: deletedAt}
	set(t, load(t, d), "Fruits", want)
	d.SetContent(path(0), []byte("damaged"))
	entries, isThere, err := register.Read(d, folder)
	check(t, err)
	if !isThere || len(entries) != 1 || entries["Fruits"] != want {
		t.Errorf("Read returned %v, %t", entries, isThere)
	}
	if string(d.Content(path(0))) != "damaged" {
		t.Error("Read changed the list")
	}
	d.SetContent(path(1), []byte("damaged"))
	if entries, _, err := register.Read(d, folder); !errors.Is(err, register.ErrUnreadable) {
		t.Errorf("Read returned %v, %v, want ErrUnreadable", entries, err)
	}
}

// twoVersions returns a disk whose list was changed twice.
func twoVersions(t testing.TB) (d *simulated.Disk, earlier, later [2][]byte, before, after map[string]register.Entry) {
	t.Helper()
	d = newDisk(t, 1)
	list := load(t, d)
	set(t, list, "Fruits", register.Entry{State: register.Live})
	earlier, before = copies(d), list.Entries()
	set(t, list, "Fruits", register.Entry{State: register.Deleted, DeletedAt: deletedAt, Passed: time.Hour})
	later, after = copies(d), list.Entries()
	check(t, list.Close())
	return d, earlier, later, before, after
}

func damaged(content []byte, index int, change byte) []byte {
	changed := bytes.Clone(content)
	changed[index] ^= change
	return changed
}

func TestEveryDamagedByteInOneCopy(t *testing.T) {
	d, _, later, _, after := twoVersions(t)
	for number := range 2 {
		for index := range later[number] {
			for _, change := range []byte{0x01, 0x80, 0xFF} {
				d.SetContent(path(number), damaged(later[number], index, change))
				d.Restart()
				expectEntries(t, fmt.Sprintf("with byte %d of copy %d damaged", index, number), load(t, d), after)
				expectCopies(t, d, later)
			}
		}
	}
}

func expectCopies(t testing.TB, d *simulated.Disk, want [2][]byte) {
	t.Helper()
	got := copies(d)
	if !bytes.Equal(got[0], want[0]) || !bytes.Equal(got[1], want[1]) {
		t.Fatalf("the copies are %q, want %q", got, want)
	}
}

func TestOneCopyIsNotUsable(t *testing.T) {
	d, earlier, later, _, after := twoVersions(t)
	for name, contents := range map[string][2][]byte{
		"the first is missing":         {nil, later[1]},
		"the second is missing":        {later[0], nil},
		"the first is empty":           {{}, later[1]},
		"the second is cut":            {later[0], later[1][:20]},
		"the first is longer":          {append(bytes.Clone(later[0]), 0), later[1]},
		"the first is older":           {earlier[0], later[1]},
		"the second is older":          {later[0], earlier[1]},
		"the second is something else": {later[0], []byte(strings.Repeat("something else ", 100))},
	} {
		t.Run(name, func(t *testing.T) {
			setCopies(d, contents)
			d.Restart()
			list := load(t, d)
			expectEntries(t, "with the other copy", list, after)
			expectCopies(t, d, later)
			set(t, list, "Orders", register.Entry{State: register.Live})
			d.Restart()
			if count := len(load(t, d).Entries()); count != len(after)+1 {
				t.Errorf("after another change, there are %d entries", count)
			}
		})
	}
}

// A sector that the drive cannot read is damage too.
func TestDriveCannotReadOneCopy(t *testing.T) {
	for number := range 2 {
		d, _, later, _, after := twoVersions(t)
		d.FailReads(path(number), 0, 10)
		expectEntries(t, "with a bad sector", load(t, d), after)
		d.Restart()
		expectCopies(t, d, later)
	}
}

func TestNoCopyIsReadable(t *testing.T) {
	// Programs print this text, so it must not say where the database is.
	const text = "the list of the collections is damaged: neither .opendivdb-collections-1 nor .opendivdb-collections-2 can be read. " +
		`"opendivdb rebuild-list" or RebuildList writes it again`
	d, _, later, _, _ := twoVersions(t)
	for name, contents := range map[string][2][]byte{
		"both damaged":             {damaged(later[0], 30, 1), damaged(later[1], 60, 1)},
		"one missing, one damaged": {nil, damaged(later[1], 60, 1)},
		"one damaged, one missing": {damaged(later[0], 60, 1), nil},
		"both empty":               {{}, {}},
	} {
		t.Run(name, func(t *testing.T) {
			setCopies(d, contents)
			d.Restart()
			before := d.Operations()
			_, err := register.Load(d, folder)
			if !errors.Is(err, register.ErrUnreadable) || err.Error() != text {
				t.Errorf("Load returned %v, want ErrUnreadable with the text %s", err, text)
			}
			if d.Operations() != before {
				t.Error("Load changed something")
			}
			expectCopies(t, d, contents)
		})
	}
}

// failingDisk returns errors for some operations.
type failingDisk struct {
	disk.Disk
	before func(operation, path string) error
}

func (f failingDisk) Create(path string) (disk.File, error) {
	if err := f.before("create", path); err != nil {
		return nil, err
	}
	return f.Disk.Create(path)
}

func (f failingDisk) Open(path string) (disk.File, error) {
	if err := f.before("open", path); err != nil {
		return nil, err
	}
	return f.Disk.Open(path)
}

func (f failingDisk) Rename(from, to string) error {
	if err := f.before("rename", to); err != nil {
		return err
	}
	return f.Disk.Rename(from, to)
}

func (f failingDisk) FlushFolder(path string) error {
	if err := f.before("flush folder", path); err != nil {
		return err
	}
	return f.Disk.FlushFolder(path)
}

// Without permission to read a copy, nobody knows whether it is the newer one.
func TestCopyCannotBeOpened(t *testing.T) {
	d, _, later, _, _ := twoVersions(t)
	for number := range 2 {
		denied := failingDisk{d, func(operation, opened string) error {
			if operation == "open" && opened == path(number) {
				return &fs.PathError{Op: "open", Path: opened, Err: syscall.EACCES}
			}
			return nil
		}}
		if _, err := register.Load(denied, folder); !errors.Is(err, fs.ErrPermission) || errors.Is(err, register.ErrUnreadable) {
			t.Errorf("Load returned %v, want the error of the disk", err)
		}
		if err := register.Create(denied, folder, nil); !errors.Is(err, fs.ErrPermission) {
			t.Errorf("Create returned %v, want the error of the disk", err)
		}
		expectCopies(t, d, later)
	}
}

// A repair can wait, because the good copy has everything.
func TestRepairFails(t *testing.T) {
	d, _, later, _, after := twoVersions(t)
	d.SetContent(path(0), damaged(later[0], 60, 1))
	isFull := true
	full := failingDisk{d, func(operation, _ string) error {
		if operation == "create" && isFull {
			return syscall.ENOSPC
		}
		return nil
	}}
	list := load(t, full)
	expectEntries(t, "on a full drive", list, after)
	isFull = false
	check(t, list.Close()) // It tries once more.
	if contents := copies(d); !bytes.Equal(contents[0], contents[1]) {
		t.Error("Close did not write the damaged copy again")
	}
	d.Restart()
	expectEntries(t, "after Close", load(t, d), after)
}

func TestNewerVersion(t *testing.T) {
	d, _, later, _, _ := twoVersions(t)
	for name, newer := range map[string][]byte{
		"another version": register.Encode(5, 9, []byte("a format that nobody knows yet")),
		"another field":   register.Encode(4, 9, []byte(`[{"Name":"Fruits","State":"live","Owner":"somebody"}]`)),
		"another ID":      register.Encode(4, 9, []byte(`[{"Name":"Fruits","State":"live","ID":"0102"}]`)),
		"no ID":           register.Encode(4, 9, []byte(`[{"Name":"Fruits","State":"live","ID":"not a hexadecimal number"}]`)),
		"another state":   register.Encode(4, 9, []byte(`[{"Name":"Fruits","State":"archived"}]`)),
	} {
		for number := range 2 {
			for _, other := range [][]byte{nil, later[0], damaged(later[0], 60, 1)} {
				contents := [2][]byte{other, other}
				contents[number] = newer
				setCopies(d, contents)
				d.Restart()
				if _, err := register.Load(d, folder); !errors.Is(err, register.ErrNewerVersion) || errors.Is(err, register.ErrUnreadable) {
					t.Errorf("%s: Load returned %v, want ErrNewerVersion", name, err)
				}
				expectCopies(t, d, contents)
			}
		}
	}
}

// Some lists have a field FinalDeletedAt, which this version does not know. Whoever wrote it relies on it, so such a list stays as it is, and is
// not lost.
func TestListWithFinalDeletion(t *testing.T) {
	const file = "ODIVDBL\x04\x01\x00\x00\x00\x00\x00\x00\x00" +
		"\x30\x7d\xc5\xec\xda\x57\xcb\xab\xaf\x16\x3f\x29\x03\x0b\xc2\x9c" +
		"\xab\x59\x4e\x95\x95\xa3\xc6\x04\x47\x4b\x3a\xac\xc2\xdc\x3c\xe6" +
		`[{"Name":"Fruits","State":"gone","DeletedAt":"2020-02-29T12:30:15.123456789Z","FinalDeletedAt":"2020-02-29T12:30:15.123456789Z"}]`
	d := newDisk(t, 1)
	contents := [2][]byte{[]byte(file), []byte(file)}
	setCopies(d, contents)
	d.Restart()
	before := d.Operations()
	_, loadErr := register.Load(d, folder)
	_, _, readErr := register.Read(d, folder)
	for operation, err := range map[string]error{
		"Load": loadErr, "Read": readErr, "CheckLost": register.CheckLost(d, folder), "Create": register.Create(d, folder, nil),
	} {
		if !errors.Is(err, register.ErrNewerVersion) || errors.Is(err, register.ErrUnreadable) {
			t.Errorf("%s returned %v, want ErrNewerVersion", operation, err)
		}
	}
	if d.Operations() != before {
		t.Error("something was changed")
	}
	expectCopies(t, d, contents)
}

// A new list knows less than one that is there, for example not what was deleted.
func TestCreateNextToAnotherList(t *testing.T) {
	d, _, later, _, _ := twoVersions(t)
	newer := register.Encode(5, 9, []byte("a format that nobody knows yet"))
	for name, test := range map[string]struct {
		contents [2][]byte
		want     error
	}{
		"both copies":                    {later, register.ErrReadable},
		"one next to a damaged one":      {[2][]byte{damaged(later[0], 60, 1), later[1]}, register.ErrReadable},
		"only one":                       {[2][]byte{later[0], nil}, register.ErrReadable},
		"a newer one next to a readable": {[2][]byte{later[0], newer}, register.ErrNewerVersion},
		"a newer one next to a damaged":  {[2][]byte{newer, damaged(later[1], 60, 1)}, register.ErrNewerVersion},
		"a newer one and nothing else":   {[2][]byte{nil, newer}, register.ErrNewerVersion},
	} {
		setCopies(d, test.contents)
		d.Restart()
		before := d.Operations()
		if err := register.Create(d, folder, map[string]register.Entry{"Orders": {State: register.Live}}); !errors.Is(err, test.want) {
			t.Errorf("%s: Create returned %v, want %v", name, err, test.want)
		}
		if d.Operations() != before {
			t.Errorf("%s: Create changed something", name)
		}
		expectCopies(t, d, test.contents)
	}
}

// The state must be the one before or after the change at each moment, and the later one as soon as the change was confirmed.
func TestEveryInterruption(t *testing.T) {
	fruits, orders := register.Entry{State: register.Live}, register.Entry{State: register.Deleted, DeletedAt: deletedAt}
	starts := map[string]func(d *simulated.Disk) map[string]register.Entry{
		"first change": func(*simulated.Disk) map[string]register.Entry { return map[string]register.Entry{} },
		"later change": func(d *simulated.Disk) map[string]register.Entry {
			list := load(t, d)
			set(t, list, "Fruits", fruits)
			check(t, list.Close())
			return list.Entries()
		},
		"with a damaged copy": func(d *simulated.Disk) map[string]register.Entry {
			list := load(t, d)
			set(t, list, "Fruits", fruits)
			check(t, list.Close())
			d.SetContent(path(1), damaged(d.Content(path(1)), 60, 1))
			return list.Entries()
		},
	}
	for name, start := range starts {
		for _, isPowerFailure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, power failure %t", name, isPowerFailure), func(t *testing.T) {
				rounds := 1
				if isPowerFailure {
					rounds = 40 // Each power failure takes something else.
				}
				for seed := range uint64(rounds) {
					for operations, isDone := 0, false; !isDone; operations++ {
						d := newDisk(t, seed)
						before := start(d)
						after := maps.Clone(before)
						after["Orders"] = orders
						// The same change is interrupted several times in a row.
						for attempt := range 3 {
							d.Restart()
							d.StopAfter(operations + attempt)
							list, err := register.Load(d, folder)
							if err == nil {
								err = list.Change(func(entries map[string]register.Entry) { entries["Orders"] = orders })
							}
							if err != nil && !errors.Is(err, simulated.ErrStopped) {
								t.Fatalf("stopped after %d operations: %v", operations, err)
							}
							isConfirmed := err == nil
							isDone = isDone || isConfirmed && attempt == 0
							if isPowerFailure {
								d.FailPower()
							} else {
								d.Restart()
							}
							got := load(t, d.Clone(rand.New(rand.NewPCG(seed, 2)))).Entries()
							if !maps.Equal(got, after) && (isConfirmed || !maps.Equal(got, before)) {
								t.Fatalf("stopped after %d operations, confirmed %t: the entries are %v", operations, isConfirmed, got)
							}
							if maps.Equal(got, after) {
								before = after // It must not go back.
							}
						}
					}
				}
			})
		}
	}
}

// If a change fails, the list goes on as before, and the next change must win over everything that the failed one left on the drive.
func TestFailedChange(t *testing.T) {
	live, deleted := register.Entry{State: register.Live}, register.Entry{State: register.Deleted, DeletedAt: deletedAt}
	type call struct{ operation, path string }
	for _, failing := range []call{
		{"create", path(0) + ".new"}, {"create", path(1) + ".new"}, {"rename", path(0)}, {"flush folder", folder},
	} {
		for _, isFlushedLater := range []bool{false, true} {
			d := newDisk(t, 1)
			isBroken := false
			errBroken := errors.New("only for this test")
			list := load(t, failingDisk{d, func(operation, path string) error {
				if isBroken && failing == (call{operation, path}) {
					return errBroken
				}
				return nil
			}})
			set(t, list, "Fruits", live)
			before := list.Entries()
			isBroken = true
			if err := list.Change(func(entries map[string]register.Entry) { entries["Fruits"] = deleted }); !errors.Is(err, errBroken) {
				t.Fatalf("%v: Change returned %v, want the error of the disk", failing, err)
			}
			expectEntries(t, "after a failed change", list, before)
			isBroken = false
			if isFlushedLater {
				check(t, list.Close()) // The state in memory must be on the drive, because others were told that nothing changed.
			} else {
				set(t, list, "Orders", live)
				before = list.Entries()
			}
			d.Restart()
			expectEntries(t, fmt.Sprintf("after %v failed", failing), load(t, d), before)
			if names := filesIn(t, d); len(names) != 2 {
				t.Errorf("after %v failed, the folder has %q", failing, names)
			}
		}
	}
}

// Whoever got an error goes on with the earlier state, so a crash must not bring the change that failed. That is only possible when the drive
// works again, and until then, everybody can see that the list is not settled.
func TestFailedChangeAndCrash(t *testing.T) {
	live, deleted := register.Entry{State: register.Live}, register.Entry{State: register.Deleted, DeletedAt: deletedAt}
	for _, failing := range []string{"rename", "flush folder"} {
		for _, failures := range []int{1, 2, 3, 4} {
			for seed := range uint64(40) { // Each power failure takes something else.
				d := newDisk(t, seed)
				left := 0
				list := load(t, failingDisk{d, func(operation, _ string) error {
					if operation == failing && left > 0 {
						left--
						return errors.New("only for this test")
					}
					return nil
				}})
				set(t, list, "Fruits", live)
				left = failures
				if err := list.Change(func(entries map[string]register.Entry) { entries["Fruits"] = deleted }); err == nil {
					t.Fatal("Change returned no error")
				}
				if failures == 1 && !list.IsSettled() {
					t.Fatalf("%s failed once, and the earlier entries were not written again", failing)
				}
				for attempt := 0; !list.IsSettled(); attempt++ {
					if attempt > failures {
						t.Fatalf("%s: the list is not settled after %d attempts", failing, attempt)
					}
					if err := list.Settle(); (err == nil) != list.IsSettled() {
						t.Fatalf("%s: Settle returned %v, and it is settled: %t", failing, err, list.IsSettled())
					}
				}
				expectEntries(t, "after a failed change", list, map[string]register.Entry{"Fruits": live})
				d.FailPower()
				if contents := copies(d); !bytes.Equal(contents[0], contents[1]) {
					t.Fatalf("%s failed %d times: the copies differ", failing, failures)
				}
				expectEntries(t, fmt.Sprintf("after %s failed %d times", failing, failures), load(t, d), map[string]register.Entry{"Fruits": live})
			}
		}
	}
}

// A change to what the list has already must bring that to the drive, if something else can be there.
func TestSameChangeAfterFailure(t *testing.T) {
	d := newDisk(t, 1)
	isBroken := false
	list := load(t, failingDisk{d, func(operation, _ string) error {
		if isBroken && operation == "flush folder" {
			return errors.New("only for this test")
		}
		return nil
	}})
	set(t, list, "Fruits", register.Entry{State: register.Live})
	isBroken = true
	same := func(map[string]register.Entry) {}
	if err := list.Change(func(entries map[string]register.Entry) { clear(entries) }); err == nil {
		t.Fatal("Change returned no error")
	}
	if err := list.Change(same); err == nil {
		t.Error("Change returned no error although something else can be on the drive")
	}
	isBroken = false
	check(t, list.Change(same))
	if !list.IsSettled() {
		t.Error("the list is not settled")
	}
	before := d.Operations()
	check(t, errors.Join(list.Change(same), list.Settle()))
	if d.Operations() != before {
		t.Error("a settled list was written")
	}
}

// As soon as the first copy is on the drive, the change counts, and saying anything else would be wrong.
func TestSecondCopyFails(t *testing.T) {
	d := newDisk(t, 1)
	isBroken := false
	list := load(t, failingDisk{d, func(operation, changed string) error {
		if isBroken && operation == "rename" && changed == path(1) {
			return errors.New("only for this test")
		}
		return nil
	}})
	set(t, list, "Fruits", register.Entry{State: register.Live})
	isBroken = true
	set(t, list, "Orders", register.Entry{State: register.Live})
	if list.IsSettled() {
		t.Error("the list is settled without the second copy")
	}
	if err := list.Settle(); err == nil {
		t.Error("Settle returned no error without the second copy")
	}
	after := list.Entries()
	expectEntries(t, "without the second copy", load(t, d.Clone(rand.New(rand.NewPCG(1, 1)))), after)
	isBroken = false
	check(t, list.Close())
	if contents := copies(d); !bytes.Equal(contents[0], contents[1]) {
		t.Error("Close did not write the second copy")
	}
}

// Everything that is written must fit before the first copy changes.
func TestFullDrive(t *testing.T) {
	d := newDisk(t, 1)
	list := load(t, d)
	set(t, list, "Fruits", register.Entry{State: register.Live})
	size, before := int64(len(d.Content(path(0)))), list.Entries()
	isFull := false
	for space := 2 * size; space < 5*size; space++ {
		d.SetSpace(space)
		err := list.Change(func(entries map[string]register.Entry) { entries["Fruits"] = register.Entry{State: register.Gone} })
		d.SetSpace(-1)
		if err == nil {
			break
		}
		isFull = true
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("Change returned %v, want ENOSPC", err)
		}
		expectEntries(t, "on a full drive", list, before)
		expectEntries(t, "on a full drive, for the next program", load(t, d.Clone(rand.New(rand.NewPCG(1, 1)))), before)
	}
	if !isFull {
		t.Error("the drive was never full")
	}
}

func TestClosed(t *testing.T) {
	d := newDisk(t, 1)
	list := load(t, d)
	set(t, list, "Fruits", register.Entry{State: register.Live})
	check(t, list.Close())
	check(t, list.Close())
	before := copies(d)
	if err := list.Change(func(entries map[string]register.Entry) { clear(entries) }); !errors.Is(err, register.ErrClosed) {
		t.Errorf("Change returned %v, want ErrClosed", err)
	}
	expectCopies(t, d, before)
}

// Reading never waits for the drive.
func TestReadingDuringAChange(t *testing.T) {
	d := newDisk(t, 1)
	isWaiting, goOn := make(chan struct{}), make(chan struct{})
	list := load(t, failingDisk{d, func(operation, changed string) error {
		if operation == "rename" && changed == path(0) {
			close(isWaiting)
			<-goOn
		}
		return nil
	}})
	var group sync.WaitGroup
	group.Go(func() { set(t, list, "Fruits", register.Entry{State: register.Live}) })
	<-isWaiting
	if entry := list.Entry("Fruits"); entry.State != "" {
		t.Errorf("before the change is on the drive, Entry returned %v", entry)
	}
	close(goOn)
	group.Wait()
}

func TestManyChangesAtOnce(t *testing.T) {
	d := newDisk(t, 1)
	list := load(t, d)
	var group sync.WaitGroup
	for number := range 20 {
		group.Go(func() {
			set(t, list, fmt.Sprint(number), register.Entry{State: register.Live})
			if list.Entry(fmt.Sprint(number)).State != register.Live {
				t.Error("a change is missing")
			}
		})
	}
	group.Wait()
	d.Restart()
	if count := len(load(t, d).Entries()); count != 20 {
		t.Errorf("there are %d entries, want 20", count)
	}
}
