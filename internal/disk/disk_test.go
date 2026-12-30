package disk_test

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"math"
	"math/rand/v2"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
)

// onEachDisk runs a test with every implementation. folder exists and is empty.
func onEachDisk(t *testing.T, test func(t *testing.T, d disk.Disk, folder string)) {
	t.Run("system", func(t *testing.T) { test(t, disk.System{}, t.TempDir()) })
	t.Run("simulated", func(t *testing.T) {
		d := simulated.New(rand.New(rand.NewPCG(1, 1)))
		if err := d.CreateFolder("db"); err != nil {
			t.Fatal(err)
		}
		test(t, d, "db")
	})
}

func create(t *testing.T, d disk.Disk, path, content string) disk.File {
	t.Helper()
	file, err := d.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	if _, err := file.WriteAt([]byte(content), 0); err != nil {
		t.Fatal(err)
	}
	return file
}

func read(t *testing.T, d disk.Disk, path string) string {
	t.Helper()
	file, err := d.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	size, err := file.Size()
	if err != nil {
		t.Fatal(err)
	}
	content, err := io.ReadAll(io.NewSectionReader(file, 0, size))
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

func TestContent(t *testing.T) {
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		path := filepath.Join(folder, "file")
		file := create(t, d, path, "first content")
		if _, err := file.WriteAt([]byte("other"), 6); err != nil {
			t.Fatal(err)
		}
		if err := file.Truncate(11); err != nil {
			t.Fatal(err)
		}
		if err := file.Flush(); err != nil {
			t.Fatal(err)
		}
		if got := read(t, d, path); got != "first other" {
			t.Errorf("the file has %q", got)
		}
		if count, err := file.ReadAt(make([]byte, 5), 8); count != 3 || !errors.Is(err, io.EOF) {
			t.Errorf("reading over the end returned %d, %v, want 3, EOF", count, err)
		}
		if _, err := file.WriteAt([]byte("end"), 13); err != nil {
			t.Fatal(err)
		}
		if got := read(t, d, path); got != "first other\x00\x00end" {
			t.Errorf("after writing behind the end, the file has %q", got)
		}
	})
}

func TestClosedFile(t *testing.T) {
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		file := create(t, d, filepath.Join(folder, "file"), "content")
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		_, writeErr := file.WriteAt([]byte("more"), 0)
		_, readErr := file.ReadAt(make([]byte, 1), 0)
		_, sizeErr := file.Size()
		for _, err := range []error{writeErr, readErr, sizeErr, file.Truncate(1), file.Flush(), file.Close()} {
			if !errors.Is(err, fs.ErrClosed) {
				t.Errorf("a closed file returned %v, want ErrClosed", err)
			}
		}
	})
}

func TestNames(t *testing.T) {
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		create(t, d, filepath.Join(folder, "b"), "of b")
		create(t, d, filepath.Join(folder, "a"), "of a")
		if err := d.CreateFolder(filepath.Join(folder, "c")); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Create(filepath.Join(folder, "a")); !errors.Is(err, fs.ErrExist) {
			t.Errorf("creating an existing file returned %v, want ErrExist", err)
		}
		if err := d.CreateFolder(filepath.Join(folder, "c")); !errors.Is(err, fs.ErrExist) {
			t.Errorf("creating an existing folder returned %v, want ErrExist", err)
		}
		if err := d.Rename(filepath.Join(folder, "b"), filepath.Join(folder, "d")); err != nil {
			t.Fatal(err)
		}
		expectEntries(t, d, folder, disk.Entry{Name: "a"}, disk.Entry{Name: "c", IsFolder: true}, disk.Entry{Name: "d"})
		if got := read(t, d, filepath.Join(folder, "d")); got != "of b" {
			t.Errorf("the renamed file has %q", got)
		}
		if err := d.Remove(filepath.Join(folder, "d")); err != nil {
			t.Fatal(err)
		}
		if err := d.FlushFolder(folder); err != nil {
			t.Errorf("FlushFolder: %v", err)
		}
		expectEntries(t, d, folder, disk.Entry{Name: "a"}, disk.Entry{Name: "c", IsFolder: true})
	})
}

func expectEntries(t *testing.T, d disk.Disk, folder string, want ...disk.Entry) {
	t.Helper()
	if entries, err := d.Entries(folder); err != nil || !slices.Equal(entries, want) {
		t.Errorf("the folder has %v, %v, want %v", entries, err, want)
	}
}

func TestMissing(t *testing.T) {
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		missing := filepath.Join(folder, "nothing")
		_, openErr := d.Open(missing)
		_, createErr := d.Create(filepath.Join(missing, "file"))
		_, entriesErr := d.Entries(missing)
		_, lockErr := d.Lock(filepath.Join(missing, "lock"))
		for name, err := range map[string]error{
			"Open": openErr, "Create": createErr, "Entries": entriesErr, "Lock": lockErr,
			"Remove": d.Remove(missing), "Rename": d.Rename(missing, missing+"2"),
			"FlushFolder": d.FlushFolder(missing), "CreateFolder": d.CreateFolder(filepath.Join(missing, "folder")),
		} {
			if !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s returned %v, want ErrNotExist", name, err)
			}
		}
	})
}

// A file that is open can still be used after its name is gone.
// The free space of a real drive is compared with what another program says, and others can use some of it meanwhile.
func TestFree(t *testing.T) {
	folder := t.TempDir()
	output, err := exec.Command("df", "-P", "-k", folder).Output()
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	kilobytes, err := strconv.ParseInt(strings.Fields(lines[len(lines)-1])[3], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	want := kilobytes << 10
	if free, err := (disk.System{}).Free(folder); err != nil || free < want-want/10 || free > want+want/10 {
		t.Errorf("Free returned %d, %v, and df says %d", free, err, want)
	}

	d := simulated.New(rand.New(rand.NewPCG(1, 1)))
	if err := d.CreateFolder("db"); err != nil {
		t.Fatal(err)
	}
	create(t, d, "db/file", "12345")
	if free, err := d.Free("db"); err != nil || free != math.MaxInt64 {
		t.Errorf("without a limit, Free returned %d, %v", free, err)
	}
	for space, want := range map[int64]int64{15: 10, 5: 0, 3: 0} {
		d.SetSpace(space)
		if free, err := d.Free("db"); err != nil || free != want {
			t.Errorf("with space for %d bytes, Free returned %d, %v, want %d", space, free, err, want)
		}
	}
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		if _, err := d.Free(filepath.Join(folder, "missing")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Free of a missing folder returned %v, want ErrNotExist", err)
		}
	})
}

func TestRemovedFileStaysOpen(t *testing.T) {
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		file := create(t, d, filepath.Join(folder, "file"), "content")
		if err := d.Remove(filepath.Join(folder, "file")); err != nil {
			t.Fatal(err)
		}
		content := make([]byte, 7)
		if _, err := file.ReadAt(content, 0); err != nil || string(content) != "content" {
			t.Errorf("reading returned %q, %v", content, err)
		}
	})
}

func TestLock(t *testing.T) {
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		path := filepath.Join(folder, "lock")
		first, err := d.Lock(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Lock(path); !errors.Is(err, disk.ErrInUse) {
			t.Errorf("a second lock returned %v, want ErrInUse", err)
		}
		expectInPlace(t, d, path, first, true)
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		second, err := d.Lock(path)
		if err != nil {
			t.Fatalf("locking again: %v", err)
		}
		defer second.Close()

		// Another file is in the place of the locked one, for example after the folder was replaced.
		if err := d.Remove(path); err != nil {
			t.Fatal(err)
		}
		expectInPlace(t, d, path, second, false)
		create(t, d, path, "")
		expectInPlace(t, d, path, second, false)
	})
}

func expectInPlace(t *testing.T, d disk.Disk, path string, lock disk.Lock, want bool) {
	t.Helper()
	if inPlace, err := d.InPlace(path, lock); err != nil || inPlace != want {
		t.Errorf("InPlace returned %t, %v, want %t", inPlace, err, want)
	}
}

func TestReadAround(t *testing.T) {
	d := simulated.New(rand.New(rand.NewPCG(1, 1)))
	content := bytes.Repeat([]byte("x"), 20_000)
	file := create(t, d, "file", string(content))
	if got, complete, err := disk.ReadAround(file, 100, 30_000); err != nil || !complete || !bytes.Equal(got, content[100:]) {
		t.Errorf("ReadAround returned %d bytes, %t, %v", len(got), complete, err)
	}
	if got, complete, err := disk.ReadAround(file, 30_000, 5); err != nil || !complete || len(got) != 0 {
		t.Errorf("behind the end, ReadAround returned %d bytes, %t, %v", len(got), complete, err)
	}
	d.FailReads("file", 9000, 9001)
	want := bytes.Clone(content[100:])
	clear(want[8192-100 : 12288-100])
	if got, complete, err := disk.ReadAround(file, 100, 30_000); err != nil || complete || !bytes.Equal(got, want) {
		t.Errorf("around a bad sector, ReadAround returned %d bytes, %t, %v", len(got), complete, err)
	}
}

func TestRemoveFolder(t *testing.T) {
	onEachDisk(t, func(t *testing.T, d disk.Disk, folder string) {
		inner := filepath.Join(folder, "inner")
		if err := d.CreateFolder(inner); err != nil {
			t.Fatal(err)
		}
		create(t, d, filepath.Join(inner, "file"), "content")
		if err := d.RemoveFolder(inner); err == nil {
			t.Error("a folder with a file was removed")
		}
		if err := d.RemoveFolder(filepath.Join(inner, "file")); err == nil {
			t.Error("a file was removed")
		}
		if content := read(t, d, filepath.Join(inner, "file")); content != "content" {
			t.Errorf("the file has %q", content)
		}
		if err := d.Remove(filepath.Join(inner, "file")); err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveFolder(inner); err != nil {
			t.Error(err)
		}
		if err := d.RemoveFolder(inner); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("removing it again returned %v, want fs.ErrNotExist", err)
		}
	})
}
