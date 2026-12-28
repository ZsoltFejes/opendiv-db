package identity

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"testing"
)

var mainState = State{
	ID:    "main copy",
	Role:  Main,
	Runs:  []Run{{ID: "first", Count: 12}, {ID: "second", Count: 6}},
	Marks: map[string]string{"Fruits": "a mark", "\xff": "a name that is not valid UTF-8"},
}

func create(t *testing.T, folder string, state State) *File {
	t.Helper()
	file, err := Create(folder, state)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return file
}

func setCount(t *testing.T, file *File, count uint64) {
	t.Helper()
	if err := file.SetCount(count); err != nil {
		t.Fatalf("SetCount(%d): %v", count, err)
	}
}

func readContent(t *testing.T, path string) []byte {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return content
}

func writeContent(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func loadedCount(t *testing.T, folder string) uint64 {
	t.Helper()
	file, err := Load(folder)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	runs := file.State().Runs
	return runs[len(runs)-1].Count
}

func TestStateSurvivesReload(t *testing.T) {
	folder := t.TempDir()
	file := create(t, folder, mainState)
	if err := file.Change(func(state *State) { state.Marks["Vegetables"] = "another mark" }); err != nil {
		t.Fatalf("Change: %v", err)
	}
	setCount(t, file, 7)
	loaded, err := Load(folder)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := mainState.clone()
	want.Marks["Vegetables"] = "another mark"
	want.Runs[1].Count = 7
	if got := loaded.State(); !reflect.DeepEqual(got, want) {
		t.Errorf("Load returned %+v, want %+v", got, want)
	}
	if got := file.State(); !reflect.DeepEqual(got, want) {
		t.Errorf("the open file has %+v, want %+v", got, want)
	}
}

func TestStateIsACopy(t *testing.T) {
	file := create(t, t.TempDir(), mainState)
	state := file.State()
	state.Marks["Fruits"] = "changed"
	state.Runs[0].Count = 99
	if got := file.State(); !reflect.DeepEqual(got, mainState) {
		t.Errorf("changing the returned state changed the file to %+v", got)
	}
}

func TestCreateKeepsExistingFile(t *testing.T) {
	folder := t.TempDir()
	create(t, folder, mainState)
	if _, err := Create(folder, State{ID: "another", Role: Backup}); !errors.Is(err, os.ErrExist) {
		t.Errorf("Create returned %v, want ErrExist", err)
	}
	if file, err := Load(folder); err != nil || file.State().ID != mainState.ID {
		t.Errorf("the first file was replaced")
	}
}

// The drive can have written any part of a slot when the power fails.
func TestInterruptedCountKeepsOneOfTheTwo(t *testing.T) {
	for _, first := range []uint64{7, 8} { // An even and an odd number of changes end in different slots.
		folder := t.TempDir()
		path := filepath.Join(folder, FileName)
		file := create(t, folder, mainState)
		for count := uint64(7); count <= first; count++ {
			setCount(t, file, count)
		}
		before := readContent(t, path)
		setCount(t, file, first+1)
		after := readContent(t, path)
		for cut := range after {
			if before[cut] == after[cut] {
				continue
			}
			for _, content := range [][]byte{
				slices.Concat(after[:cut], before[cut:]),
				slices.Concat(before[:cut], after[cut:]),
			} {
				writeContent(t, path, content)
				if got := loadedCount(t, folder); got != first && got != first+1 {
					t.Fatalf("cut at byte %d: count %d, want %d or %d", cut, got, first, first+1)
				}
				reopened, err := Load(folder)
				if err != nil {
					t.Fatal(err)
				}
				setCount(t, reopened, first+2)
				if got := loadedCount(t, folder); got != first+2 {
					t.Fatalf("cut at byte %d: the next count is %d, want %d", cut, got, first+2)
				}
			}
		}
	}
}

func TestInterruptedChangeKeepsOneOfTheTwo(t *testing.T) {
	folder, otherFolder := t.TempDir(), t.TempDir()
	create(t, folder, mainState)
	create(t, otherFolder, State{ID: "new", Role: Main})
	content := readContent(t, filepath.Join(otherFolder, FileName))
	for cut := 0; cut <= len(content); cut += 97 {
		writeContent(t, filepath.Join(folder, FileName+".new"), content[:cut])
		file, err := Load(folder)
		if err != nil || !reflect.DeepEqual(file.State(), mainState) {
			t.Fatalf("with %d bytes of the next version: %v", cut, err)
		}
	}
	file, err := Load(folder)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Change(func(state *State) { state.ID = "changed" }); err != nil {
		t.Fatalf("Change with an unfinished file in the way: %v", err)
	}
	if file, err := Load(folder); err != nil || file.State().ID != "changed" {
		t.Errorf("the change was not stored: %v", err)
	}
	if entries, err := os.ReadDir(folder); err != nil || len(entries) != 1 {
		t.Errorf("files after the change: %v, %v, want one", entries, err)
	}
}

func TestSetCountNeedsNoSpace(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, FileName)
	file := create(t, folder, mainState)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	setCount(t, file, 1<<60)
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() {
		t.Error("SetCount replaced the file or changed its size")
	}
}

func TestCountNeverFalls(t *testing.T) {
	folder := t.TempDir()
	file := create(t, folder, mainState)
	setCount(t, file, 7)
	setCount(t, file, 7)
	rename := func(from, to string) {
		if err := os.Rename(filepath.Join(folder, from), filepath.Join(folder, to)); err != nil {
			t.Fatal(err)
		}
	}
	rename(FileName, "elsewhere")
	if err := file.SetCount(7); !errors.Is(err, ErrMissing) {
		t.Errorf("SetCount with the same count returned %v without the file, want ErrMissing", err)
	}
	rename("elsewhere", FileName)
	if err := file.SetCount(6); err == nil {
		t.Error("SetCount accepted a lower count")
	}
	if got := loadedCount(t, folder); got != 7 {
		t.Errorf("count is %d, want 7", got)
	}
	if err := create(t, t.TempDir(), State{ID: "no runs", Role: Main}).SetCount(1); err == nil {
		t.Error("SetCount accepted a file without runs")
	}
}

func TestFlushOrder(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, FileName)
	file := create(t, folder, mainState)
	old := readContent(t, path)
	var flushed []string
	file.flushFile = func(flushedFile *os.File) error {
		flushed = append(flushed, filepath.Base(flushedFile.Name()))
		if flushedFile.Name() != path && !bytes.Equal(readContent(t, path), old) {
			t.Error("the old file was replaced before the new one was on the drive")
		}
		return nil
	}
	file.flushFolder = func(flushedFolder string) error {
		flushed = append(flushed, "folder")
		if flushedFolder != folder || bytes.Equal(readContent(t, path), old) {
			t.Error("the folder was flushed before the file was replaced")
		}
		return nil
	}
	if err := file.Change(func(state *State) { state.ID = "changed" }); err != nil {
		t.Fatal(err)
	}
	setCount(t, file, 7)
	if want := []string{FileName + ".new", "folder", FileName}; !slices.Equal(flushed, want) {
		t.Errorf("flushed %v, want %v", flushed, want)
	}
}

func TestFailedFlush(t *testing.T) {
	errFlush := errors.New("the drive does not answer")
	folder := t.TempDir()
	file := create(t, folder, mainState)
	flushFile, flushFolder := file.flushFile, file.flushFolder

	file.flushFile = func(*os.File) error { return errFlush }
	if err := file.Change(func(state *State) { state.ID = "changed" }); !errors.Is(err, errFlush) {
		t.Errorf("Change returned %v, want the error of the flush", err)
	}
	if loaded, err := Load(folder); err != nil || !reflect.DeepEqual(loaded.State(), mainState) {
		t.Errorf("the old state is gone: %v", err)
	}
	if entries, err := os.ReadDir(folder); err != nil || len(entries) != 1 {
		t.Errorf("files after the failed change: %v, %v, want one", entries, err)
	}
	if err := file.SetCount(7); !errors.Is(err, errFlush) {
		t.Errorf("SetCount returned %v, want the error of the flush", err)
	}
	file.flushFile = flushFile
	setCount(t, file, 7) // The failed attempt must not be in the way.

	file.flushFolder = func(string) error { return errFlush }
	if err := file.Change(func(state *State) { state.ID = "changed" }); !errors.Is(err, errFlush) {
		t.Errorf("Change returned %v, want the error of the folder's flush", err)
	}
	if err := file.SetCount(7); !errors.Is(err, errFlush) {
		t.Errorf("SetCount returned %v although the change before is not on the drive", err)
	}
	file.flushFolder = flushFolder
	setCount(t, file, 7)
}

func TestDamagedFile(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, FileName)
	create(t, folder, mainState)
	content := readContent(t, path)
	damage := func(positions ...int) []byte {
		damaged := bytes.Clone(content)
		for _, position := range positions {
			damaged[position] ^= 1
		}
		return damaged
	}
	for name, damaged := range map[string][]byte{
		"empty":                  {},
		"only the counters":      content[:bodyStart],
		"one byte short":         content[:len(content)-1],
		"one byte more":          append(bytes.Clone(content), 'x'),
		"changed state":          damage(len(content) - 5),
		"changed checksum":       damage(bodyStart),
		"both counters damaged":  damage(0, slotDistance),
		"written by a later one": encodeWithVersion(t, mainState, formatVersion+1),
	} {
		writeContent(t, path, damaged)
		if _, err := Load(folder); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: Load returned %v, want ErrDamaged", name, err)
		}
	}
	writeContent(t, path, damage(0))
	if _, err := Load(folder); err != nil {
		t.Errorf("with one damaged counter: %v", err)
	}
}

func encodeWithVersion(t *testing.T, state State, version int) []byte {
	t.Helper()
	content, _, err := encode(state, version)
	if err != nil {
		t.Fatal(err)
	}
	return content
}

func TestMissingFile(t *testing.T) {
	folder := t.TempDir()
	if _, err := Load(folder); !errors.Is(err, ErrMissing) {
		t.Errorf("Load of a folder without the file returned %v, want ErrMissing", err)
	}
	if _, err := Load(filepath.Join(folder, "nothing")); !errors.Is(err, ErrMissing) {
		t.Errorf("Load of a missing folder returned %v, want ErrMissing", err)
	}
	if err := os.Mkdir(filepath.Join(folder, FileName), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(folder); !errors.Is(err, ErrDamaged) {
		t.Errorf("Load of a folder in place of the file returned %v, want ErrDamaged", err)
	}
}

func TestEveryOperationNoticesAnotherFile(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, FileName)
	file := create(t, folder, mainState)
	older := readContent(t, path)
	setCount(t, file, 7)
	current := readContent(t, path)

	otherFolder := t.TempDir()
	create(t, otherFolder, State{ID: "another", Role: Backup})
	another := readContent(t, filepath.Join(otherFolder, FileName))

	operations := map[string]func() error{
		"Check":    file.Check,
		"SetCount": func() error { return file.SetCount(8) },
		"Change":   func() error { return file.Change(func(state *State) { state.ID = "changed" }) },
	}
	for name, operation := range operations {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := operation(); !errors.Is(err, ErrMissing) {
			t.Errorf("%s without the file returned %v, want ErrMissing", name, err)
		}
		if _, err := os.Stat(path); err == nil {
			t.Errorf("%s created the missing file", name)
		}
		for kind, content := range map[string][]byte{"another": another, "an older": older, "a damaged": current[:100]} {
			writeContent(t, path, content)
			if err := operation(); !errors.Is(err, ErrReplaced) {
				t.Errorf("%s with %s file returned %v, want ErrReplaced", name, kind, err)
			}
			if !bytes.Equal(readContent(t, path), content) {
				t.Errorf("%s changed %s file", name, kind)
			}
		}
		writeContent(t, path, current)
	}
	if err := file.Check(); err != nil {
		t.Errorf("Check with the right file again: %v", err)
	}
	setCount(t, file, 8)
}

// After a failed flush nobody knows what the drive has of the new counter, so the retry must not touch the old one.
func TestRetryKeepsTheCounterOnTheDrive(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, FileName)
	file := create(t, folder, mainState)
	setCount(t, file, 7)
	confirmed := readContent(t, path)
	flushFile := file.flushFile
	file.flushFile = func(*os.File) error { return errors.New("the drive does not answer") }
	if err := file.SetCount(8); err == nil {
		t.Fatal("SetCount ignored the error of the flush")
	}
	file.flushFile = flushFile
	setCount(t, file, 9)
	_, slot, _ := decodeSlots(confirmed)
	start := slot * slotDistance
	if got := readContent(t, path); !bytes.Equal(got[start:start+slotSize], confirmed[start:start+slotSize]) {
		t.Error("the retry overwrote the counter that was on the drive")
	}
	if got := loadedCount(t, folder); got != 9 {
		t.Errorf("count is %d, want 9", got)
	}
}

func TestCountOfAnotherProgram(t *testing.T) {
	folder := t.TempDir()
	create(t, folder, mainState)
	first, err := Load(folder)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Load(folder)
	if err != nil {
		t.Fatal(err)
	}
	setCount(t, first, 9)
	for name, operation := range map[string]func() error{
		"Check":    second.Check,
		"SetCount": func() error { return second.SetCount(7) },
		"Change":   func() error { return second.Change(func(state *State) { state.ID = "changed" }) },
	} {
		if err := operation(); !errors.Is(err, ErrReplaced) {
			t.Errorf("%s after another program counted returned %v, want ErrReplaced", name, err)
		}
	}
	if got := loadedCount(t, folder); got != 9 {
		t.Errorf("count is %d, want the 9 of the other program", got)
	}
}

func TestReload(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, FileName)
	create(t, folder, mainState)
	older := readContent(t, path)
	first, err := Load(folder)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Load(folder)
	if err != nil {
		t.Fatal(err)
	}
	setCount(t, first, 9)
	if err := first.Change(func(state *State) {
		state.Runs = append(state.Runs, Run{ID: "third", Count: 1})
		state.Marks["Herbs"] = "a new mark"
	}); err != nil {
		t.Fatal(err)
	}
	if err := second.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if got, want := second.State(), first.State(); !reflect.DeepEqual(got, want) {
		t.Errorf("after Reload the state is %+v, want %+v", got, want)
	}
	setCount(t, second, 2)

	current := readContent(t, path)
	for name, change := range map[string]func(state *State){
		"another ID":     func(state *State) { state.ID = "another" },
		"another role":   func(state *State) { state.Role = Backup },
		"a missing run":  func(state *State) { state.Runs = state.Runs[:2] },
		"a lower count":  func(state *State) { state.Runs[2].Count = 1 },
		"a missing mark": func(state *State) { delete(state.Marks, "Fruits") },
		"another mark":   func(state *State) { state.Marks["Fruits"] = "changed" },
	} {
		state := second.State()
		change(&state)
		writeContent(t, path, encodeWithVersion(t, state, formatVersion))
		if err := second.Reload(); !errors.Is(err, ErrReplaced) {
			t.Errorf("Reload with %s returned %v, want ErrReplaced", name, err)
		}
	}
	writeContent(t, path, older)
	if err := second.Reload(); !errors.Is(err, ErrReplaced) {
		t.Errorf("Reload of an older version returned %v, want ErrReplaced", err)
	}
	writeContent(t, path, current)
	if err := second.Check(); err != nil {
		t.Errorf("a failed Reload changed the state: %v", err)
	}
}

// The program before may have ended between writing and flushing.
func TestLoadedFileIsFlushedFirst(t *testing.T) {
	folder := t.TempDir()
	create(t, folder, mainState)
	file, err := Load(folder)
	if err != nil {
		t.Fatal(err)
	}
	var flushed []string
	file.flushFile = func(*os.File) error { flushed = append(flushed, "file"); return nil }
	file.flushFolder = func(string) error { flushed = append(flushed, "folder"); return nil }
	setCount(t, file, 6)
	setCount(t, file, 6)
	if want := []string{"file", "folder"}; !slices.Equal(flushed, want) {
		t.Errorf("flushed %v, want %v once", flushed, want)
	}
}

func TestRealFlushesAreUsed(t *testing.T) {
	file := newFile(t.TempDir())
	closed, err := os.Create(filepath.Join(t.TempDir(), "file"))
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.flushFile(closed); !errors.Is(err, os.ErrClosed) {
		t.Errorf("flushing a closed file returned %v, want ErrClosed", err)
	}
	if err := file.flushFolder(filepath.Join(file.folder, "nothing")); runtime.GOOS != "windows" && !errors.Is(err, os.ErrNotExist) {
		t.Errorf("flushing a missing folder returned %v, want ErrNotExist", err)
	}
}

func TestOlderCountOfZero(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, FileName)
	create(t, folder, State{ID: "main", Role: Main, Runs: []Run{{ID: "first"}}})
	older := readContent(t, path)
	file, err := Load(folder)
	if err != nil {
		t.Fatal(err)
	}
	setCount(t, file, 5)
	writeContent(t, path, older)
	if err := file.Check(); !errors.Is(err, ErrReplaced) {
		t.Errorf("Check returned %v, want ErrReplaced", err)
	}
}
