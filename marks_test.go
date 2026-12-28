package opendivdb

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// The volume with the documents disappears after they were seen, and leaves an empty folder behind.
func TestMarkInTheWrongFolderIsNotRecorded(t *testing.T) {
	folder, elsewhere := t.TempDir(), filepath.Join(t.TempDir(), "volume")
	database, err := Open(Config{Path: folder})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Collection("Fruits").Write("apple", 1); err != nil {
		t.Fatal(err)
	}
	source, err := database.Source()
	if err != nil {
		t.Fatal(err)
	}
	path, marks := filepath.Join(folder, "Fruits"), database.repository.marks
	hasDocuments := func() (bool, error) { return database.repository.hasDocuments("Fruits") }
	replaceFolder := func(from, to string) {
		t.Helper()
		if err := os.Rename(from, to); err != nil {
			t.Fatal(err)
		}
	}
	for disappearsAt := 1; disappearsAt <= 2; disappearsAt++ {
		calls := 0
		marked, err := marks.put("Fruits", source.identity, func() (bool, error) {
			found, err := hasDocuments()
			if calls++; calls == disappearsAt {
				replaceFolder(path, elsewhere)
				if err := os.Mkdir(path, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			return found, err
		})
		if marked || !errors.Is(err, ErrUnavailable) {
			t.Errorf("put returned %t, %v, want ErrUnavailable", marked, err)
		}
		if recorded := source.identity.State().Marks; len(recorded) != 0 {
			t.Errorf("the mark of the wrong folder was recorded: %v", recorded)
		}
		replaceFolder(path, filepath.Join(t.TempDir(), "substitute"))
		replaceFolder(elsewhere, path)
	}
	if marked, err := source.MarkCollection("Fruits"); err != nil || !marked {
		t.Fatalf("MarkCollection with the volume back returned %t, %v", marked, err)
	}
}

// A substitute folder must never have the same mark as the right one, however it got its mark.
func TestUnrecordedMarkIsReplaced(t *testing.T) {
	folder := t.TempDir()
	database, err := Open(Config{Path: folder})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Collection("Fruits").Write("apple", 1); err != nil {
		t.Fatal(err)
	}
	if err := database.repository.store.SetMark("Fruits", "left behind"); err != nil {
		t.Fatal(err)
	}
	source, err := database.Source()
	if err != nil {
		t.Fatal(err)
	}
	if marked, err := source.MarkCollection("Fruits"); err != nil || !marked {
		t.Fatalf("MarkCollection returned %t, %v", marked, err)
	}
	if mark, err := database.repository.store.Mark("Fruits"); err != nil || mark == "left behind" || mark != source.identity.State().Marks["Fruits"] {
		t.Errorf("the folder has the mark %q, %v", mark, err)
	}
}

func TestMissingIsConfirmed(t *testing.T) {
	apple := Document{ID: "apple"}
	errMissing, errGone := ErrNotFound, ErrUnavailable
	for name, test := range map[string]struct {
		loads  []error // the results of reading the document, one after the other
		checks []error // the results of looking for the mark
		want   error
	}{
		"found":                          {[]error{nil}, nil, nil},
		"unreadable":                     {[]error{ErrUnreadable}, nil, ErrUnreadable},
		"deleted":                        {[]error{errMissing, errMissing}, []error{nil, nil}, ErrNotFound},
		"volume gone":                    {[]error{errMissing}, []error{errGone}, ErrUnavailable},
		"volume back after first look":   {[]error{errMissing, nil}, []error{nil}, nil},
		"volume gone during second look": {[]error{errMissing, errMissing}, []error{nil, errGone}, ErrUnavailable},
		"damaged when back":              {[]error{errMissing, ErrUnreadable}, []error{nil}, ErrUnreadable},
	} {
		loads, checks := slices.Clone(test.loads), slices.Clone(test.checks)
		next := func(results *[]error) error {
			if len(*results) == 0 {
				t.Fatalf("%s: one step too many", name)
			}
			result := (*results)[0]
			*results = (*results)[1:]
			return result
		}
		_, err := confirmMissing(func() (Document, error) { return apple, next(&loads) }, func() error { return next(&checks) })
		if !errors.Is(err, test.want) || len(loads) != 0 || len(checks) != 0 {
			t.Errorf("%s: returned %v with %d steps left, want %v", name, err, len(loads)+len(checks), test.want)
		}
	}
}

// Two programs can overlap for a moment, for example while the next version of a program starts.
func TestSourceAcceptsOverlap(t *testing.T) {
	config := Config{Path: t.TempDir()}
	var sources []*Source
	for range 2 {
		database, err := Open(config)
		if err != nil {
			t.Fatal(err)
		}
		source, err := database.Source()
		if err != nil {
			t.Fatal(err)
		}
		sources = append(sources, source)
	}
	var positions []Position
	for _, source := range []*Source{sources[0], sources[0], sources[1], sources[0], sources[1], sources[1]} {
		position, err := source.Advance()
		if err != nil {
			t.Fatalf("Advance: %v", err)
		}
		if err := source.Check(); err != nil {
			t.Errorf("Check: %v", err)
		}
		positions = append(positions, position)
	}
	for _, source := range sources {
		if err := source.Check(); err != nil {
			t.Errorf("Check: %v", err)
		}
		for _, position := range positions {
			if !source.Reached(position) {
				t.Errorf("%v is not known any more", position)
			}
		}
	}
	if _, err := sources[0].repository.write("Fruits", "apple", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if marked, err := sources[0].MarkCollection("Fruits"); err != nil || !marked {
		t.Fatalf("MarkCollection returned %t, %v", marked, err)
	}
	if err := sources[1].Check(); err != nil {
		t.Fatal(err)
	}
	if _, recorded := sources[1].repository.marks.of("Fruits"); !recorded {
		t.Error("the other program does not know the mark")
	}
}

// Many runs for one program would push out the runs that backups have to find again.
func TestFailedAdvanceDoesNotAddRuns(t *testing.T) {
	folder := t.TempDir()
	database, err := Open(Config{Path: folder})
	if err != nil {
		t.Fatal(err)
	}
	source, err := database.Source()
	if err != nil {
		t.Fatal(err)
	}
	// Without permission to read the folder, files in it can be replaced, but the folder cannot be flushed.
	if err := os.Chmod(folder, 0o300); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(folder, 0o755)
	if _, err := os.ReadDir(folder); err == nil {
		t.Skip("this user can read everything")
	}
	for range 5 {
		if _, err := source.Advance(); !errors.Is(err, os.ErrPermission) {
			t.Fatalf("Advance returned %v, want the error of the flush", err)
		}
	}
	if err := os.Chmod(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Advance(); err != nil {
		t.Fatal(err)
	}
	if runs := source.identity.State().Runs; len(runs) != 1 {
		t.Errorf("there are %d runs, want 1: %v", len(runs), runs)
	}
}
