package disk

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

const (
	folderPermissions = 0o755
	filePermissions   = 0o644
)

// System is the disk of the operating system.
type System struct{}

type systemFile struct{ *os.File }

func (f systemFile) Size() (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// Flush also makes the drive write its cache. On macOS, some file systems cannot do that, for example those of other computers. There, the
// content is only handed to the drive.
func (f systemFile) Flush() error { return f.Sync() }

func openFile(path string, flags int) (File, error) {
	file, err := os.OpenFile(path, os.O_RDWR|flags, filePermissions)
	if err != nil {
		return nil, err
	}
	return systemFile{file}, nil
}

// Create creates a file.
func (System) Create(path string) (File, error) { return openFile(path, os.O_CREATE|os.O_EXCL) }

// Open opens a file.
func (System) Open(path string) (File, error) { return openFile(path, 0) }

// Remove removes a file or an empty folder.
func (System) Remove(path string) error { return os.Remove(path) }

// Rename gives a file another name.
func (System) Rename(from, to string) error { return os.Rename(from, to) }

// CreateFolder creates a folder.
func (System) CreateFolder(path string) error { return os.Mkdir(path, folderPermissions) }

// RemoveFolder removes an empty folder.
func (System) RemoveFolder(path string) error {
	for {
		// Remove of the package os would also remove a file or a link.
		err := syscall.Rmdir(path)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EINTR) {
			return &fs.PathError{Op: "rmdir", Path: path, Err: err}
		}
	}
}

// Entries returns the content of a folder.
func (System) Entries(path string) ([]Entry, error) {
	found, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	entries := make([]Entry, 0, len(found))
	for _, one := range found {
		entry := Entry{Name: one.Name(), IsFolder: one.IsDir()}
		if one.Type()&fs.ModeSymlink != 0 {
			info, err := os.Stat(filepath.Join(path, one.Name()))
			entry.IsFolder, entry.Err = err == nil && info.IsDir(), err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// FlushFolder waits until the names in a folder are on the drive. It does nothing on file systems that cannot flush folders.
func (System) FlushFolder(path string) error {
	folder, err := os.Open(path)
	if err != nil {
		return err
	}
	err = folder.Sync()
	if errors.Is(err, syscall.EINVAL) || errors.Is(err, errors.ErrUnsupported) {
		err = nil
	}
	return errors.Join(err, folder.Close())
}

type systemLock struct{ *os.File }

// Close unlocks the file before it closes it. Closing alone is not enough while this program starts another one, because that has a copy of
// each open file for a moment, and the lock would only end with the last copy.
func (l systemLock) Close() error {
	return errors.Join(flock(l.File, syscall.LOCK_UN), l.File.Close())
}

func flock(file *os.File, operation int) error {
	for {
		if err := syscall.Flock(int(file.Fd()), operation); !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

// Lock locks a file.
func (System) Lock(path string) (Lock, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, filePermissions)
	if err != nil {
		return nil, err
	}
	err = flock(file, syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		err = ErrInUse
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("locking %s: %w", path, err), file.Close())
	}
	return systemLock{file}, nil
}

// InPlace reports whether path still leads to the locked file.
func (System) InPlace(path string, lock Lock) (bool, error) {
	locked, ok := lock.(systemLock)
	if !ok {
		return false, errors.New("the lock is not from this disk")
	}
	wanted, err := locked.Stat()
	if err != nil {
		return false, err
	}
	found, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return os.SameFile(wanted, found), nil
}

// OpenFileLimit returns how many files this program can have open at the same time.
func OpenFileLimit() (uint64, error) {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return 0, fmt.Errorf("reading the limit for open files: %w", err)
	}
	return uint64(limit.Cur), nil
}
