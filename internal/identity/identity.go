// Package identity keeps the small file that says which database a folder is.
package identity

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// FileName is the name of the file in the folder of a database.
const FileName = ".opendivdb-identity"

// The file starts with two slots for the counter of the last run. A change of the counter overwrites the older slot, so the
// other one is always complete, whenever the power fails. The slots are far enough apart that no drive writes both at once.
// The rest of the file is the checksum of the state in hexadecimal and the state itself.
const (
	formatVersion   = 1
	filePermissions = 0o644
	slotCount       = 2
	slotDistance    = 4096
	slotSize        = 8 + sha256.Size
	bodyStart       = slotCount * slotDistance
	checksumSize    = 2 * sha256.Size
	headerSize      = bodyStart + checksumSize
)

var (
	// ErrMissing reports that the folder has no identity file.
	ErrMissing = errors.New("identity file is missing")
	// ErrDamaged reports an identity file that cannot be read.
	ErrDamaged = errors.New("identity file is damaged")
	// ErrNewerVersion reports an identity file that a newer version of this library wrote. It is not damaged.
	ErrNewerVersion = errors.New("identity file was written by a newer version of the library")
	// ErrReplaced reports that the folder now has another identity file, or an older version of it.
	ErrReplaced = errors.New("identity file was replaced")
)

// Role says how a database is used.
type Role string

const (
	// Main is a database that programs write to.
	Main Role = "main"
	// Backup is a database that only follows a main copy.
	Backup Role = "backup"
)

// Run is a time during which a main copy was open, with the number of times it told a backup about its documents.
type Run struct {
	ID    string
	Count uint64
}

// State is the content of the file.
type State struct {
	// ID is random and belongs to this folder.
	ID   string
	Role Role
	// Source is the ID of the main copy that a backup follows. It is empty until the backup received something.
	Source string
	// Runs are the runs of a main copy from first to last, or the last run that a backup heard of.
	Runs []Run
	// Kept are the collections in which a backup has documents that the main copy lost, in alphabetical order.
	Kept []string
	// Missing are the collections that the main copy misses although nobody deleted them there, in alphabetical order.
	Missing []string
	// LastContact is when a backup last had an answer of its main copy, by its own clock. It can be up to an hour later than this.
	LastContact time.Time
}

func (s State) clone() State {
	s.Runs, s.Kept, s.Missing = slices.Clone(s.Runs), slices.Clone(s.Kept), slices.Clone(s.Missing)
	return s
}

// File is the identity file of one folder. It is complete after a power failure at any moment, with the state before or
// after the last change. It is safe for concurrent use. If somebody else changes the file, every method
// that uses it returns ErrReplaced.
type File struct {
	folder      string
	flushFile   func(file *os.File) error
	flushFolder func(folder string) error

	mutex    sync.Mutex
	state    State
	checksum string
	// attempted is a counter that SetCount could not flush, or 0. The file can have it already.
	attempted uint64
	// fileFlushed and folderFlushed are false if the content of the file or its place in the folder may not be on the drive.
	// The program that wrote it before can have ended just before flushing.
	fileFlushed, folderFlushed bool
}

func newFile(folder string) *File {
	return &File{folder: folder, flushFile: (*os.File).Sync, flushFolder: disk.System{}.FlushFolder}
}

// Create writes the file for a folder that has none.
func Create(folder string, state State) (*File, error) {
	file := newFile(folder)
	if _, err := os.Lstat(file.path()); !isMissing(err) {
		return nil, errors.Join(fmt.Errorf("creating identity file in %s: %w", folder, fs.ErrExist), err)
	}
	if err := file.replace(state); err != nil {
		return nil, err
	}
	return file, nil
}

// Load reads the file of a folder. It returns ErrMissing, ErrDamaged or ErrNewerVersion if that is not possible.
func Load(folder string) (*File, error) {
	file := newFile(folder)
	content, err := os.ReadFile(file.path())
	if isMissing(err) {
		return nil, fmt.Errorf("%w: %s", ErrMissing, file.path())
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDamaged, err)
	}
	file.state, file.checksum, err = decode(content)
	if errors.Is(err, ErrNewerVersion) {
		return nil, fmt.Errorf("%s: %w", file.path(), err)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrDamaged, file.path(), err)
	}
	return file, nil
}

func (f *File) path() string {
	return filepath.Join(f.folder, FileName)
}

// State returns a copy of the content.
func (f *File) State() State {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.state.clone()
}

// LastRun returns the last run without copying the others. It is empty if there is none.
func (f *File) LastRun() Run {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if len(f.state.Runs) == 0 {
		return Run{}
	}
	return f.state.Runs[len(f.state.Runs)-1]
}

// Check returns ErrMissing or ErrReplaced if the file is not the one that was loaded, for example because the volume with
// the folder was disconnected.
func (f *File) Check() error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.check()
}

// check is called with the mutex held.
func (f *File) check() error {
	return f.withFile(os.O_RDONLY, func(file *os.File) error {
		_, err := f.freeSlot(file)
		return err
	})
}

// Change replaces the state by what change makes of it. It is on the drive when Change returns.
func (f *File) Change(change func(state *State)) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if err := f.check(); err != nil {
		return err
	}
	changed := f.state.clone()
	change(&changed)
	return f.replace(changed)
}

// SetCount sets the counter of the last run, which can only rise. It is on the drive when SetCount returns. It overwrites a
// part of the file, so on most file systems it also works when the drive is full.
func (f *File) SetCount(count uint64) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if len(f.state.Runs) == 0 {
		return errors.New("counting in identity file: there is no run")
	}
	last := &f.state.Runs[len(f.state.Runs)-1]
	if count < last.Count {
		return fmt.Errorf("counting in identity file: %d is less than %d", count, last.Count)
	}
	if err := f.withFile(os.O_RDWR, func(file *os.File) error { return f.writeCount(file, count) }); err != nil {
		return err
	}
	last.Count = count
	return f.finishReplacing()
}

// writeCount is called with the mutex held.
func (f *File) writeCount(file *os.File, count uint64) error {
	slot, err := f.freeSlot(file)
	if err != nil {
		return err
	}
	if !f.fileFlushed {
		if err := f.flushFile(file); err != nil {
			return fmt.Errorf("writing identity file: %w", err)
		}
		f.fileFlushed = true
	}
	if count == lastCount(f.state) {
		return nil
	}
	f.attempted = count
	if _, err := file.WriteAt(encodeSlot(count), int64(slot)*slotDistance); err != nil {
		return fmt.Errorf("writing identity file: %w", err)
	}
	if err := f.flushFile(file); err != nil {
		return fmt.Errorf("writing identity file: %w", err)
	}
	f.attempted = 0
	return nil
}

// withFile is called with the mutex held.
func (f *File) withFile(flags int, use func(file *os.File) error) error {
	file, err := os.OpenFile(f.path(), flags, 0)
	if isMissing(err) {
		return fmt.Errorf("%w: %s", ErrMissing, f.path())
	}
	if err != nil {
		return fmt.Errorf("opening identity file: %w", err)
	}
	return errors.Join(use(file), file.Close())
}

// freeSlot returns the slot that can be overwritten, because the other one has the counter that is on the drive. It returns
// ErrReplaced if file does not have the state in memory.
func (f *File) freeSlot(file *os.File) (int, error) {
	header := make([]byte, headerSize)
	if _, err := file.ReadAt(header, 0); err != nil {
		return 0, fmt.Errorf("%w: %w", ErrReplaced, err)
	}
	count, slot, valid := decodeSlots(header)
	if valid && string(header[bodyStart:]) == f.checksum {
		switch {
		case count == lastCount(f.state):
			return (slot + 1) % slotCount, nil
		case f.attempted != 0 && count == f.attempted:
			return slot, nil // Nobody knows whether this counter is on the drive.
		}
	}
	return 0, fmt.Errorf("%w: %s", ErrReplaced, f.path())
}

// replace is called with the mutex held, or before anything else can use the file.
func (f *File) replace(state State) error {
	content, checksum, err := encode(state, formatVersion)
	if err != nil {
		return err
	}
	temporaryPath := f.path() + ".new"
	err = f.createFile(temporaryPath, content)
	if err == nil {
		err = os.Rename(temporaryPath, f.path())
	}
	if err != nil {
		return errors.Join(fmt.Errorf("writing identity file: %w", err), removeFile(temporaryPath))
	}
	f.state, f.checksum, f.attempted = state.clone(), checksum, 0
	f.fileFlushed, f.folderFlushed = true, false
	return f.finishReplacing()
}

func (f *File) createFile(path string, content []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, filePermissions)
	if err != nil {
		return err
	}
	_, err = file.Write(content)
	if err == nil {
		err = f.flushFile(file)
	}
	return errors.Join(err, file.Close())
}

// finishReplacing makes sure that the folder leads to the new version of the file after a power failure.
func (f *File) finishReplacing() error {
	if f.folderFlushed {
		return nil
	}
	if err := f.flushFolder(f.folder); err != nil {
		return fmt.Errorf("writing identity file: %w", err)
	}
	f.folderFlushed = true
	return nil
}

func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !isMissing(err) {
		return err
	}
	return nil
}

func isMissing(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

// body is what follows the checksum.
type body struct {
	Version int
	State   State
}

func encode(state State, version int) (content []byte, checksum string, err error) {
	var encoded bytes.Buffer
	if err := gob.NewEncoder(&encoded).Encode(body{Version: version, State: state}); err != nil {
		return nil, "", fmt.Errorf("encoding identity file: %w", err)
	}
	sum := sha256.Sum256(encoded.Bytes())
	checksum = hex.EncodeToString(sum[:])
	content = make([]byte, bodyStart, headerSize+encoded.Len())
	for slot := range slotCount {
		copy(content[slot*slotDistance:], encodeSlot(lastCount(state)))
	}
	content = append(content, checksum...)
	return append(content, encoded.Bytes()...), checksum, nil
}

func decode(content []byte) (State, string, error) {
	if len(content) < headerSize {
		return State{}, "", errors.New("it is too short")
	}
	checksum, encoded := string(content[bodyStart:headerSize]), content[headerSize:]
	if sum := sha256.Sum256(encoded); hex.EncodeToString(sum[:]) != checksum {
		return State{}, "", errors.New("its checksum is wrong")
	}
	// A newer version can have another State, so the version is read alone first.
	var written struct{ Version int }
	if err := gob.NewDecoder(bytes.NewReader(encoded)).Decode(&written); err != nil {
		return State{}, "", err
	}
	if written.Version > formatVersion {
		return State{}, "", fmt.Errorf("%w: it has format %d, and this version reads format %d", ErrNewerVersion, written.Version, formatVersion)
	}
	if written.Version < formatVersion {
		return State{}, "", fmt.Errorf("it has the unknown format %d", written.Version)
	}
	var decoded body
	if err := gob.NewDecoder(bytes.NewReader(encoded)).Decode(&decoded); err != nil {
		return State{}, "", err
	}
	count, _, valid := decodeSlots(content)
	if !valid {
		return State{}, "", errors.New("both counters are damaged")
	}
	if runs := decoded.State.Runs; len(runs) > 0 {
		runs[len(runs)-1].Count = count
	}
	return decoded.State, checksum, nil
}

func lastCount(state State) uint64 {
	if len(state.Runs) == 0 {
		return 0
	}
	return state.Runs[len(state.Runs)-1].Count
}

func encodeSlot(count uint64) []byte {
	encoded := binary.BigEndian.AppendUint64(make([]byte, 0, slotSize), count)
	sum := sha256.Sum256(encoded)
	return append(encoded, sum[:]...)
}

// decodeSlots returns the highest counter and its slot. It is not valid if both slots are damaged.
func decodeSlots(content []byte) (count uint64, slot int, valid bool) {
	for candidate := range slotCount {
		encoded := content[candidate*slotDistance:][:slotSize]
		candidateCount := binary.BigEndian.Uint64(encoded)
		if bytes.Equal(encoded, encodeSlot(candidateCount)) && (!valid || candidateCount > count) {
			count, slot, valid = candidateCount, candidate, true
		}
	}
	return count, slot, valid
}
