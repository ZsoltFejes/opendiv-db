package drive_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/drive"
)

func TestFlushFolder(t *testing.T) {
	folder := t.TempDir()
	if err := drive.FlushFolder(folder); err != nil {
		t.Errorf("FlushFolder: %v", err)
	}
	if err := drive.FlushFolder(filepath.Join(folder, "nothing")); runtime.GOOS != "windows" && !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("FlushFolder of a missing folder returned %v, want ErrNotExist", err)
	}
}

// Nobody can see from outside whether a folder was flushed. But macOS refuses to flush its null device.
func TestFlushIsReal(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("only macOS returns an error that can be recognised")
	}
	if err := drive.FlushFolder(os.DevNull); err == nil {
		t.Error("FlushFolder did not try to flush")
	}
}
