package replication

import (
	"errors"
	"io/fs"
	"os"
	"sync"
	"testing"
	"testing/fstest"
	"time"
)

// preparedPair is a state that many tests start with. Its files are made once and then copied, because flushing them takes most of the time.
type preparedPair struct {
	prepare func(t testing.TB, both *pair)

	mutex        sync.Mutex
	main, backup fstest.MapFS
	// end is when the state was reached. In each bubble, the time starts again before that.
	end time.Time
}

// open returns a pair with the state. Both sides are open, and neither runs.
func (p *preparedPair) open(t testing.TB) *pair {
	t.Helper()
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.main == nil {
		both := newPair(t)
		p.prepare(t, both)
		if err := errors.Join(both.backup.Close(), both.database.Close()); err != nil {
			t.Fatal(err)
		}
		p.main, p.backup, p.end = filesOf(t, both.mainFolder), filesOf(t, both.backupFolder), time.Now()
	}
	time.Sleep(time.Until(p.end))
	mainFolder, backupFolder := t.TempDir(), t.TempDir()
	if err := errors.Join(os.CopyFS(mainFolder, p.main), os.CopyFS(backupFolder, p.backup)); err != nil {
		t.Fatal(err)
	}
	return newPairIn(t, mainFolder, backupFolder)
}

func filesOf(t testing.TB, folder string) fstest.MapFS {
	t.Helper()
	files, root := make(fstest.MapFS), os.DirFS(folder)
	err := fs.WalkDir(root, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			files[path] = &fstest.MapFile{Mode: fs.ModeDir | 0o755}
			return nil
		}
		content, err := fs.ReadFile(root, path)
		files[path] = &fstest.MapFile{Data: content, Mode: 0o644}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

var copiedPairs sync.Map // From the number of documents to its preparedPair.

// newCopiedPair returns a pair of which the backup has a number of documents of Fruits and one of Herbs. See pair.copied.
func newCopiedPair(t testing.TB, count int) *pair {
	t.Helper()
	prepared, _ := copiedPairs.LoadOrStore(count, &preparedPair{prepare: func(t testing.TB, both *pair) { both.copied(t, count) }})
	return prepared.(*preparedPair).open(t)
}
