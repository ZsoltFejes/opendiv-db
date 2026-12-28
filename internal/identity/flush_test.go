package identity

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestFlushFolder(t *testing.T) {
	folder := t.TempDir()
	if err := flushFolder(folder); err != nil {
		t.Errorf("flushFolder: %v", err)
	}
	if err := flushFolder(filepath.Join(folder, "nothing")); runtime.GOOS != "windows" && !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("flushFolder of a missing folder returned %v, want ErrNotExist", err)
	}
}

// Nobody can see from outside whether a folder was flushed. But macOS refuses to flush its null device.
func TestFlushIsReal(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("only macOS returns an error that can be recognised")
	}
	if err := flushFolder(os.DevNull); err == nil {
		t.Error("flushFolder did not try to flush")
	}
}
