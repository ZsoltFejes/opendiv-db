// Package simulated has a disk in memory that behaves as badly as a real one may: when the power fails, everything that was not
// flushed can be lost in any combination. Only tests use it.
package simulated

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

var (
	// ErrStopped is the error of every operation after the simulated program was stopped.
	ErrStopped = errors.New("simulated: the program was stopped")
	// ErrFailed is the error of operations that fail because of SetFailures or SetReadFailures.
	ErrFailed = errors.New("simulated: the drive failed")
)

// Disk is a simulated disk with an empty top folder, whose path is "". It is safe for concurrent use. If only one goroutine uses
// it, everything that happens depends only on the given source of random numbers.
type Disk struct {
	mutex  sync.Mutex
	random *rand.Rand
	top    *node
	// program is the number of the running program. Files that an earlier one opened do nothing.
	program    int
	operations int
	// left is the number of operations until the program is stopped, or negative.
	left                         int
	failures, readFailures, away float64
	space                        int64
	// meanwhile can be nil.
	meanwhile func()
}

// node is a file or a folder.
type node struct {
	isFolder bool

	names, flushedNames map[string]*node
	pendingNames        []nameChange

	content, flushed []byte
	pending          []change
	// settled is how many changes there were before the pending ones.
	settled int

	locked     bool
	bytesRead  int64
	unreadable []byteRange
}

// nameChange is one operation on the names of a folder. The names of a map entry without a node are removed.
type nameChange map[string]*node

type change struct {
	offset   int
	data     []byte
	truncate bool
}

// New returns an empty disk.
func New(random *rand.Rand) *Disk {
	return &Disk{random: random, top: newFolder(), left: -1, space: -1}
}

func newFolder() *node {
	return &node{isFolder: true, names: map[string]*node{}, flushedNames: map[string]*node{}}
}

func (n nameChange) apply(names map[string]*node) {
	for name, target := range n {
		if target == nil {
			delete(names, name)
		} else {
			names[name] = target
		}
	}
}

func (c change) apply(content []byte) []byte {
	if c.truncate {
		if missing := c.offset - len(content); missing > 0 {
			return append(content, make([]byte, missing)...)
		}
		return content[:c.offset]
	}
	if missing := c.offset + len(c.data) - len(content); missing > 0 {
		content = append(content, make([]byte, missing)...)
	}
	copy(content[c.offset:], c.data)
	return content
}

// Clone returns another disk that goes on from the same state, with a new program. Of the settings, it has only the parts that cannot
// be read.
func (d *Disk) Clone(random *rand.Rand) *Disk {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return &Disk{random: random, top: d.top.clone(make(map[*node]*node)), left: -1, space: -1}
}

// clone needs the nodes that were cloned already, because a file is in the names, the flushed names and the changes of its folder.
func (n *node) clone(done map[*node]*node) *node {
	if n == nil || done[n] != nil {
		return done[n]
	}
	cloned := &node{
		isFolder: n.isFolder, content: bytes.Clone(n.content), flushed: bytes.Clone(n.flushed), pending: slices.Clone(n.pending), settled: n.settled,
		bytesRead: n.bytesRead, unreadable: slices.Clone(n.unreadable),
	}
	done[n] = cloned
	if !n.isFolder {
		return cloned
	}
	cloneNames := func(names map[string]*node) map[string]*node {
		clones := make(map[string]*node, len(names))
		for name, target := range names {
			clones[name] = target.clone(done)
		}
		return clones
	}
	cloned.names, cloned.flushedNames = cloneNames(n.names), cloneNames(n.flushedNames)
	for _, change := range n.pendingNames {
		cloned.pendingNames = append(cloned.pendingNames, cloneNames(change))
	}
	return cloned
}

// StopAfter stops the program after a number of operations that change something. Restart or FailPower starts it again.
func (d *Disk) StopAfter(operations int) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.left = operations
}

// Operations returns how many operations that change something were done so far.
func (d *Disk) Operations() int {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.operations
}

// SetFailures sets the share of operations that fail, of those that change something. A failed write leaves a part, and a failed flush of a file forgets what it did
// not write. That of a folder does not.
func (d *Disk) SetFailures(share float64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.failures = share
}

// SetReadFailures sets the share of operations that fail, of those that open, lock, read or look at something. The error says nothing about the
// content.
func (d *Disk) SetReadFailures(share float64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.readFailures = share
}

// SetAway sets the share of attempts to open, remove or rename a file that do not find it, although it is there. This is what a program
// sees if somebody moves the folder away and back.
func (d *Disk) SetAway(share float64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.away = share
}

// findFile is find for the operations that SetAway is about.
func (d *Disk) findFile(operation, targetPath string) (*node, error) {
	if d.away > 0 && d.random.Float64() < d.away {
		return nil, &fs.PathError{Op: operation, Path: targetPath, Err: fs.ErrNotExist}
	}
	return d.find(targetPath)
}

// SetSpace limits the size of all files together. A negative number is no limit.
func (d *Disk) SetSpace(size int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.space = size
}

// SetMeanwhile sets what others do while an operation runs, or nil. It is called in the middle of each write, cut and flush of a file, and
// after a file was opened or read, or its size was found out, or it was flushed, before the caller learns the result. A flush does not have
// what is written while it runs.
func (d *Disk) SetMeanwhile(do func()) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.meanwhile = do
}

// letOthers is called without the mutex.
func (d *Disk) letOthers() {
	d.mutex.Lock()
	do := d.meanwhile
	d.mutex.Unlock()
	if do != nil {
		do()
	}
}

// FailReads makes a part of a file unreadable, like a bad sector. What is written there can be read again, because a drive puts another
// sector in the place of a bad one then. If the file is cut, the part behind the cut does not belong to it any more, and when it grows again,
// it gets other sectors. A power failure that takes the write or the cut back does not bring the bad sector back.
func (d *Disk) FailReads(filePath string, from, to int64) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if file, err := d.find(filePath); err == nil {
		file.unreadable = nil
		if from < to {
			file.unreadable = []byteRange{{from, to}}
		}
	}
}

// Content returns what a program would read from a file, or nil if there is none.
func (d *Disk) Content(filePath string) []byte {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	file, err := d.find(filePath)
	if err != nil {
		return nil
	}
	return append([]byte{}, file.content...)
}

// SetContent changes a file on the drive itself, also for programs that have it open. If content is nil, it removes the file.
func (d *Disk) SetContent(filePath string, content []byte) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	folder, name, err := d.parent(filePath)
	if err != nil {
		panic(err)
	}
	if content == nil {
		nameChange{name: nil}.apply(folder.names)
		nameChange{name: nil}.apply(folder.flushedNames)
		folder.pendingNames = slices.DeleteFunc(folder.pendingNames, func(change nameChange) bool { _, found := change[name]; return found })
		return
	}
	file := folder.names[name]
	if file == nil {
		file = &node{}
		nameChange{name: file}.apply(folder.names)
		nameChange{name: file}.apply(folder.flushedNames)
	}
	file.settle(len(file.pending))
	file.content, file.flushed = bytes.Clone(content), bytes.Clone(content)
}

// BytesRead returns how much was read from a file since it was created.
func (d *Disk) BytesRead(filePath string) int64 {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	file, err := d.find(filePath)
	if err != nil {
		return 0
	}
	return file.bytesRead
}

// Restart ends the program and lets the next one use the disk. The operating system goes on, so nothing is lost.
func (d *Disk) Restart() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.program++
	d.left = -1
	unlock(d.top)
}

func unlock(target *node) {
	target.locked = false
	for _, child := range target.names {
		unlock(child)
	}
}

// FailPower ends the program and the operating system. What was flushed stays, and any part of the rest, torn or replaced by
// garbage.
func (d *Disk) FailPower() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.program++
	d.left = -1
	// Drives usually write nearly everything or nearly nothing, so random parts alone would miss much.
	keep := []float64{0, 0.3, 0.7, 0.95, 1}[d.random.IntN(5)]
	d.lose(d.top, keep)
}

func (d *Disk) lose(target *node, keep float64) {
	target.locked = false
	if target.isFolder {
		for _, change := range target.pendingNames {
			if d.random.Float64() < keep {
				change.apply(target.flushedNames)
			}
		}
		target.pendingNames, target.names = nil, maps.Clone(target.flushedNames)
		for _, name := range slices.Sorted(maps.Keys(target.names)) {
			d.lose(target.names[name], keep)
		}
		return
	}
	content := target.flushed
	for _, change := range target.pending {
		switch {
		case d.random.Float64() < keep:
		case change.truncate || d.random.IntN(3) > 0:
			continue
		case d.random.IntN(2) == 0:
			change.data = change.data[:d.random.IntN(len(change.data)+1)]
		default:
			change.data = bytes.Repeat([]byte{byte(d.random.IntN(4) * 85)}, len(change.data)) // 0x00, 0x55, 0xAA or 0xFF
		}
		content = change.apply(content)
	}
	target.settle(len(target.pending))
	target.content, target.flushed = bytes.Clone(content), content
}

// settle forgets the first pending changes.
func (n *node) settle(count int) {
	n.pending, n.settled = slices.Clone(n.pending[count:]), n.settled+count
}

// find is called with the mutex held, like all functions below that are not methods of an interface.
func (d *Disk) find(targetPath string) (*node, error) {
	current := d.top
	for part := range strings.SplitSeq(path.Clean(targetPath), "/") {
		if part == "." || part == "" { // Paths with and without a slash in front lead to the same.
			continue
		}
		if !current.isFolder || current.names[part] == nil {
			return nil, &fs.PathError{Op: "find", Path: targetPath, Err: fs.ErrNotExist}
		}
		current = current.names[part]
	}
	return current, nil
}

func (d *Disk) parent(targetPath string) (*node, string, error) {
	folderPath, name := path.Split(path.Clean(targetPath))
	folder, err := d.find(folderPath)
	return folder, name, err
}

// step is called before each operation that changes something. It returns ErrFailed if the operation must fail.
func (d *Disk) step() error {
	if d.left == 0 {
		return ErrStopped
	}
	if d.left > 0 {
		d.left--
	}
	d.operations++
	if d.failures > 0 && d.random.Float64() < d.failures {
		return ErrFailed
	}
	return nil
}

// look is called before each operation that SetReadFailures is about. It returns ErrFailed if the operation must fail.
func (d *Disk) look() error {
	if d.left == 0 {
		return ErrStopped
	}
	if d.readFailures > 0 && d.random.Float64() < d.readFailures {
		return ErrFailed
	}
	return nil
}

func (d *Disk) changeNames(folder *node, change nameChange) {
	change.apply(folder.names)
	folder.pendingNames = append(folder.pendingNames, change)
}

func (d *Disk) add(targetPath string, created *node) error {
	if err := d.step(); err != nil {
		return err
	}
	folder, name, err := d.parent(targetPath)
	if err != nil {
		return err
	}
	if folder.names[name] != nil {
		return &fs.PathError{Op: "create", Path: targetPath, Err: fs.ErrExist}
	}
	d.changeNames(folder, nameChange{name: created})
	return nil
}

// Create creates a file.
func (d *Disk) Create(filePath string) (disk.File, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	created := &node{}
	if err := d.add(filePath, created); err != nil {
		return nil, err
	}
	return &file{disk: d, node: created, program: d.program}, nil
}

// CreateFolder creates a folder.
func (d *Disk) CreateFolder(folderPath string) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.add(folderPath, newFolder())
}

// Open opens a file.
func (d *Disk) Open(filePath string) (disk.File, error) {
	defer d.letOthers()
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if err := d.look(); err != nil {
		return nil, err
	}
	found, err := d.findFile("open", filePath)
	if err != nil {
		return nil, err
	}
	if found.isFolder {
		return nil, &fs.PathError{Op: "open", Path: filePath, Err: syscall.EISDIR}
	}
	return &file{disk: d, node: found, program: d.program}, nil
}

// Remove removes a file or an empty folder.
func (d *Disk) Remove(targetPath string) error { return d.remove(targetPath, false) }

// RemoveFolder removes an empty folder.
func (d *Disk) RemoveFolder(folderPath string) error { return d.remove(folderPath, true) }

func (d *Disk) remove(targetPath string, mustBeFolder bool) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if err := d.step(); err != nil {
		return err
	}
	found, err := d.findFile("remove", targetPath)
	if err != nil {
		return err
	}
	if mustBeFolder && !found.isFolder {
		return &fs.PathError{Op: "remove", Path: targetPath, Err: syscall.ENOTDIR}
	}
	if len(found.names) > 0 {
		return &fs.PathError{Op: "remove", Path: targetPath, Err: syscall.ENOTEMPTY}
	}
	folder, name, err := d.parent(targetPath)
	if err != nil {
		return err
	}
	d.changeNames(folder, nameChange{name: nil})
	return nil
}

// Rename gives a file another name in the same folder. A power failure leaves it with one of the two.
func (d *Disk) Rename(from, to string) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if err := d.step(); err != nil {
		return err
	}
	moved, err := d.findFile("rename", from)
	if err != nil {
		return err
	}
	folder, oldName, err := d.parent(from)
	if err != nil {
		return err
	}
	target, newName, err := d.parent(to)
	if err != nil {
		return err
	}
	if target != folder {
		return fmt.Errorf("simulated: renaming %s to another folder is not possible", from)
	}
	d.changeNames(folder, nameChange{oldName: nil, newName: moved})
	return nil
}

// Entries returns the content of a folder.
func (d *Disk) Entries(folderPath string) ([]disk.Entry, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if err := d.look(); err != nil {
		return nil, err
	}
	folder, err := d.find(folderPath)
	if err != nil {
		return nil, err
	}
	entries := make([]disk.Entry, 0, len(folder.names))
	for _, name := range slices.Sorted(maps.Keys(folder.names)) {
		entries = append(entries, disk.Entry{Name: name, IsFolder: folder.names[name].isFolder})
	}
	return entries, nil
}

// FlushFolder flushes the names in a folder.
func (d *Disk) FlushFolder(folderPath string) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	failed := d.step()
	if failed != nil && !errors.Is(failed, ErrFailed) {
		return failed
	}
	folder, err := d.find(folderPath)
	if err != nil {
		return err
	}
	for _, change := range folder.pendingNames {
		if failed == nil || d.random.IntN(2) == 0 {
			change.apply(folder.flushedNames)
		}
	}
	if failed == nil {
		folder.pendingNames = nil
	}
	return failed
}

type lock struct {
	disk    *Disk
	node    *node
	program int
}

// Lock locks a file.
func (d *Disk) Lock(filePath string) (disk.Lock, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	found, err := d.find(filePath)
	if errors.Is(err, fs.ErrNotExist) {
		found = &node{}
		err = d.add(filePath, found)
	}
	if err != nil {
		return nil, err
	}
	if err := d.look(); err != nil {
		return nil, err
	}
	if found.locked {
		return nil, disk.ErrInUse
	}
	found.locked = true
	return &lock{disk: d, node: found, program: d.program}, nil
}

func (l *lock) Close() error {
	l.disk.mutex.Lock()
	defer l.disk.mutex.Unlock()
	if l.program == l.disk.program {
		l.node.locked = false
	}
	return nil
}

// Free returns how much is left of the space that SetSpace set, for the whole disk.
func (d *Disk) Free(folderPath string) (int64, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if err := d.look(); err != nil {
		return 0, err
	}
	if _, err := d.find(folderPath); err != nil {
		return 0, err
	}
	if d.space < 0 {
		return math.MaxInt64, nil
	}
	return max(0, d.space-d.top.size()), nil
}

// InPlace reports whether filePath still leads to the locked file.
func (d *Disk) InPlace(filePath string, held disk.Lock) (bool, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if err := d.look(); err != nil {
		return false, err
	}
	locked, ok := held.(*lock)
	if !ok {
		return false, errors.New("simulated: the lock is not from this disk")
	}
	found, err := d.find(filePath)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return found == locked.node, err
}

type file struct {
	disk    *Disk
	node    *node
	program int
	closed  bool
}

// usable is called with the mutex of the disk held.
func (f *file) usable() error {
	switch {
	case f.program != f.disk.program || f.disk.left == 0:
		return ErrStopped
	case f.closed:
		return fs.ErrClosed
	}
	return nil
}

func (f *file) ReadAt(target []byte, offset int64) (int, error) {
	defer f.disk.letOthers()
	f.disk.mutex.Lock()
	defer f.disk.mutex.Unlock()
	if err := cmp.Or(f.usable(), f.disk.look()); err != nil {
		return 0, err
	}
	wanted := byteRange{offset, offset + int64(len(target))}
	if slices.ContainsFunc(f.node.unreadable, wanted.overlaps) {
		return 0, syscall.EIO
	}
	if offset >= int64(len(f.node.content)) {
		return 0, io.EOF
	}
	count := copy(target, f.node.content[offset:])
	f.node.bytesRead += int64(count)
	if count < len(target) {
		return count, io.EOF
	}
	return count, nil
}

func (f *file) change(change change) {
	f.node.replaceSectors(change)
	f.node.content = change.apply(f.node.content)
	f.node.pending = append(f.node.pending, change)
}

// byteRange is the part of a file from one position up to another.
type byteRange struct{ from, to int64 }

func (r byteRange) overlaps(other byteRange) bool { return r.from < other.to && other.from < r.to }

// replaceSectors makes exactly the part of a file readable that is written or cut off.
func (n *node) replaceSectors(change change) {
	start, end := int64(change.offset), int64(change.offset+len(change.data))
	if change.truncate {
		end = math.MaxInt64
	}
	var remaining []byteRange
	for _, bad := range n.unreadable {
		for _, part := range []byteRange{{bad.from, min(bad.to, start)}, {max(bad.from, end), bad.to}} {
			if part.from < part.to {
				remaining = append(remaining, part)
			}
		}
	}
	n.unreadable = remaining
}

func (f *file) WriteAt(data []byte, offset int64) (int, error) {
	f.disk.letOthers()
	f.disk.mutex.Lock()
	defer f.disk.mutex.Unlock()
	if err := f.usable(); err != nil {
		return 0, err
	}
	written, err := len(data), f.disk.step()
	switch {
	case errors.Is(err, ErrFailed):
		written = f.disk.random.IntN(len(data) + 1)
	case err != nil:
		return 0, err
	case f.disk.space >= 0:
		others := f.disk.top.size() - int64(len(f.node.content))
		if available := f.disk.space - others - offset; offset+int64(written) > int64(len(f.node.content)) && int64(written) > available {
			written, err = int(max(0, available)), syscall.ENOSPC
		}
	}
	if written > 0 {
		f.change(change{offset: int(offset), data: bytes.Clone(data[:written])})
	}
	return written, err
}

func (n *node) size() int64 {
	size := int64(len(n.content))
	for _, child := range n.names {
		size += child.size()
	}
	return size
}

func (f *file) Truncate(length int64) error {
	f.disk.letOthers()
	f.disk.mutex.Lock()
	defer f.disk.mutex.Unlock()
	if err := f.usable(); err != nil {
		return err
	}
	if err := f.disk.step(); err != nil {
		return err
	}
	f.change(change{offset: int(length), truncate: true})
	return nil
}

func (f *file) Size() (int64, error) {
	defer f.disk.letOthers()
	f.disk.mutex.Lock()
	defer f.disk.mutex.Unlock()
	return int64(len(f.node.content)), cmp.Or(f.usable(), f.disk.look())
}

func (f *file) Flush() error {
	f.disk.mutex.Lock()
	until := f.node.settled + len(f.node.pending)
	f.disk.mutex.Unlock()
	f.disk.letOthers()
	defer f.disk.letOthers()
	return f.flush(until)
}

// flush flushes the changes up to a number, unless another flush did that meanwhile. If that one failed, only its caller learns it.
func (f *file) flush(until int) error {
	f.disk.mutex.Lock()
	defer f.disk.mutex.Unlock()
	if err := f.usable(); err != nil {
		return err
	}
	failed := f.disk.step()
	if failed != nil && !errors.Is(failed, ErrFailed) {
		return failed
	}
	count := max(0, until-f.node.settled)
	for _, change := range f.node.pending[:count] {
		if failed == nil || f.disk.random.IntN(2) == 0 {
			f.node.flushed = change.apply(f.node.flushed)
		}
	}
	f.node.settle(count)
	return failed
}

func (f *file) Close() error {
	f.disk.mutex.Lock()
	defer f.disk.mutex.Unlock()
	if f.closed {
		return fs.ErrClosed
	}
	f.closed = true
	return nil
}
