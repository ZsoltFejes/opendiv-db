package drive_test

import (
	"errors"
	"io/fs"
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
