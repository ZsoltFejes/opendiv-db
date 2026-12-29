package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLiesInside(t *testing.T) {
	root := t.TempDir()
	for _, folder := range []string{"data/collection", "data2", "other/data"} {
		if err := os.MkdirAll(filepath.Join(root, folder), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for link, target := range map[string]string{"link-to-data": "data", "link-into-data": "data/collection", "link-out": "other", "data/link-to-other": "other"} {
		if err := os.Symlink(filepath.Join(root, target), filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range []struct {
		inner, outer string
		want         bool
	}{
		{"data", "data", true},
		{"data/collection", "data", true},
		{"data/new/deeper", "data", true},
		{"data", "data/collection", false},
		{"data2", "data", false},
		{"data2/new", "data", false},
		{"new", "data", false},
		{"other/data", "data", false},
		{"other/../data/new", "data", true},

		{"link-to-data", "data", true},
		{"link-to-data/new", "data", true},
		{"link-into-data/new", "data", true},
		{"data/new", "link-to-data", true},
		{"other/new", "link-to-data", false},
		{"link-out/data", "data", false},
		// This would be a collection of the database, wherever the files are.
		{"data/link-to-other", "data", true},
		{"data/link-to-other/new", "data", true},

		// The database does not exist yet.
		{"missing", "missing", true},
		{"missing/certificate", "missing", true},
		{"missing/certificate", "missing/data", false},
		{"missing/data/a/b", "missing/data", true},
		{"MISSING/certificate", "missing", true},
		{"missing2", "missing", false},
		{"B\u00fccher/certificate", "Bu\u0308cher", true},
		{"link-to-data/missing/certificate", "data/missing", true},
		{"data/missing/certificate", "link-to-data/missing", true},
		{"data2/missing", "data/missing", false},
	} {
		if inside := liesInside(filepath.Join(root, test.inner), filepath.Join(root, test.outer)); inside != test.want {
			t.Errorf("liesInside(%s, %s) returned %t", test.inner, test.outer, inside)
		}
	}
}

func TestLiesInsideWithOtherLetterCase(t *testing.T) {
	disks := map[string]string{"temporary folder": t.TempDir()}
	if disk := os.Getenv("OPENDIVDB_TEST_DISK"); disk != "" {
		folder, err := os.MkdirTemp(disk, "folders")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(folder)
		disks["test disk"] = folder
	}
	for name, root := range disks {
		if err := os.Mkdir(filepath.Join(root, "data"), 0o755); err != nil {
			t.Fatal(err)
		}
		// Only on some disks is this the same folder.
		_, err := os.Stat(filepath.Join(root, "DATA"))
		same := err == nil
		if inside := liesInside(filepath.Join(root, "DATA", "certificate"), filepath.Join(root, "data")); inside != same {
			t.Errorf("%s: the folder counts as inside: %t, want %t", name, inside, same)
		}
	}
}

func TestBrokenLink(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"good": "data", "nowhere": "missing", "circle": "circle"} {
		if err := os.Symlink(filepath.Join(root, target), filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	for path, want := range map[string]bool{
		"data": false, "good": false, "good/new/deeper": false, "missing": false, "missing/new": false,
		"nowhere": true, "nowhere/data": true, "circle": true, "circle/a/b": true,
	} {
		if broken := hasBrokenLink(filepath.Join(root, path)); broken != want {
			t.Errorf("hasBrokenLink(%s) returned %t", path, broken)
		}
	}
}
