package opendivdb

import (
	"errors"
	"os"
	"testing"
)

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
