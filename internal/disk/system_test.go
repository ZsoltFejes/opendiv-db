package disk_test

import (
	"bufio"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// lockPath makes the test program lock a file and wait until its input ends or it is killed.
const lockPath = "OPENDIVDB_TEST_LOCK"

// limitFiles makes a test change how many files its program can open.
const limitFiles = "OPENDIVDB_TEST_LIMIT_FILES"

// held is the lock of the other program. Without it, the file would be closed as soon as nobody uses it any more.
var held disk.Lock

func TestMain(m *testing.M) {
	if path := os.Getenv(lockPath); path != "" {
		var err error
		if held, err = (disk.System{}).Lock(path); err != nil {
			os.Exit(1)
		}
		os.Stdout.WriteString("locked\n")
		_, _ = io.Copy(io.Discard, os.Stdin) // If nothing could ever wake it up, Go would end the program.
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestLockEndsWithItsProgram(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")
	program := exec.Command(os.Args[0])
	program.Env = append(os.Environ(), lockPath+"="+path)
	output, err := program.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := program.StdinPipe(); err != nil { // Wait closes it.
		t.Fatal(err)
	}
	if err := program.Start(); err != nil {
		t.Fatal(err)
	}
	if line, err := bufio.NewReader(output).ReadString('\n'); line != "locked\n" {
		t.Fatalf("the other program said %q, %v", line, err)
	}
	if _, err := (disk.System{}).Lock(path); !errors.Is(err, disk.ErrInUse) {
		t.Errorf("Lock returned %v, want ErrInUse", err)
	}
	if err := program.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = program.Wait() // It was killed, which is an error.
	lock, err := disk.System{}.Lock(path)
	if err != nil {
		t.Fatalf("Lock after the program was killed: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Error(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Errorf("the file of the lock: %v", err)
	}
}

func TestLinks(t *testing.T) {
	folder, other := t.TempDir(), t.TempDir()
	for name, target := range map[string]string{"folder": other, "nowhere": filepath.Join(other, "nothing")} {
		if err := os.Symlink(target, filepath.Join(folder, name)); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := disk.System{}.Entries(folder)
	if err != nil || len(entries) != 2 {
		t.Fatalf("Entries returned %v, %v", entries, err)
	}
	if entries[0] != (disk.Entry{Name: "folder", IsFolder: true}) {
		t.Errorf("a link to a folder is %v", entries[0])
	}
	if entries[1].Name != "nowhere" || !errors.Is(entries[1].Err, fs.ErrNotExist) {
		t.Errorf("a link that leads nowhere is %v", entries[1])
	}
}

func TestFolderWithoutPermission(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may read everything")
	}
	folder := t.TempDir()
	closed := filepath.Join(folder, "closed")
	if err := os.Mkdir(closed, 0); err != nil {
		t.Fatal(err)
	}
	if entries, err := (disk.System{}).Entries(folder); err != nil || len(entries) != 1 || !entries[0].IsFolder {
		t.Errorf("Entries returned %v, %v", entries, err)
	}
	if _, err := (disk.System{}).Entries(closed); !errors.Is(err, fs.ErrPermission) {
		t.Errorf("Entries of the folder returned %v, want ErrPermission", err)
	}
}

// Nobody can see from outside whether a folder was flushed. But macOS refuses to flush its null device.
func TestFolderFlushIsReal(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("only macOS returns an error that can be recognised")
	}
	if err := (disk.System{}).FlushFolder(os.DevNull); err == nil {
		t.Error("FlushFolder did not try to flush")
	}
}

// The test program sets a limit for itself, so it runs in a program of its own.
func TestOpenFileLimit(t *testing.T) {
	if os.Getenv(limitFiles) == "" {
		program := exec.Command(os.Args[0], "-test.run=^TestOpenFileLimit$")
		program.Env = append(os.Environ(), limitFiles+"=yes")
		if output, err := program.CombinedOutput(); err != nil {
			t.Errorf("%v: %s", err, output)
		}
		return
	}
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	limit.Cur = 123
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	if found, err := disk.OpenFileLimit(); found != 123 || err != nil {
		t.Errorf("OpenFileLimit returned %d, %v, want 123", found, err)
	}
}

// A link belongs to whoever made it, and Remove would take it away.
func TestRemoveFolderLeavesLinks(t *testing.T) {
	folder := t.TempDir()
	target, link := filepath.Join(folder, "target"), filepath.Join(folder, "link")
	if err := errors.Join(os.Mkdir(target, 0o755), os.Symlink(target, link)); err != nil {
		t.Fatal(err)
	}
	if err := (disk.System{}).RemoveFolder(link); err == nil {
		t.Error("RemoveFolder of a link returned no error")
	}
	if entries, err := os.ReadDir(folder); err != nil || len(entries) != 2 {
		t.Errorf("the folder has %v, %v, want the link and its target", entries, err)
	}
}

// While a program starts another one, that has a copy of each open file for a moment. It must not keep the lock.
func TestClosedLockIsFreeAlthoughACopyIsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")
	lock, err := disk.System{}.Lock(path)
	if err != nil {
		t.Fatal(err)
	}
	copied, err := syscall.Dup(int(lock.(interface{ Fd() uintptr }).Fd()))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(copied)
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := disk.System{}.Lock(path)
	if err != nil {
		t.Fatalf("after Close, Lock returned %v", err)
	}
	if err := again.Close(); err != nil {
		t.Error(err)
	}
}
