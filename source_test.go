package opendivdb

import (
	"errors"
	"os"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// Many runs for one program would push out the runs that backups have to find again.
func TestFailedAdvanceDoesNotAddRuns(t *testing.T) {
	folder := t.TempDir()
	source, err := openInside(t, disk.System{}, Config{Path: folder}).Source()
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
