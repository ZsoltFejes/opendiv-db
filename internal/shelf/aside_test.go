package shelf_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// withLeftover returns a disk on which recovery sets a data file aside: no journal knows it, and the one that the journal names is gone. The
// leftover file has the number 9.
func withLeftover(t testing.TB, seed uint64) (d *simulated.Disk, leftover string) {
	t.Helper()
	d = diskOf(t, seed)
	s := open(t, d, plain())
	write(t, s, "apple", "2")
	check(t, s.Flush())
	d.Restart()
	leftover = createDataFile(t, d, 9, record.Record{Kind: record.Document, Number: 1, ID: "apple", Body: []byte("1")})
	d.SetContent(folder+"/"+datafile.Name(1), nil)
	d.SetContent(leftover, d.Content(leftover)) // This is on the drive, also after a power failure.
	check(t, d.FlushFolder(folder))
	return d, leftover
}

// Somebody put a damaged file back in its place, and it is set aside again. Both files can have the last copy of something.
func TestFileAsideIsNeverReplaced(t *testing.T) {
	for name, interrupt := range map[string]func(d *simulated.Disk){"killed": (*simulated.Disk).Restart, "power failure": (*simulated.Disk).FailPower} {
		for seed := range uint64(20) {
			for operation, isComplete := 0, false; !isComplete; operation++ {
				d, path := withLeftover(t, seed)
				before := d.Content(path)
				d.SetContent(path+".damaged", []byte("a last copy"))
				d.StopAfter(operation)
				_, err := shelf.Open(d, folder, plain())
				if err != nil && !errors.Is(err, simulated.ErrStopped) {
					t.Fatal(err)
				}
				isComplete = err == nil
				interrupt(d)
				open(t, d, plain())
				if first, second := d.Content(path+".damaged"), d.Content(path+".2.damaged"); string(first) != "a last copy" || !bytes.Equal(second, before) {
					t.Fatalf("%s at operation %d with seed %d: the files are %v, want both with their content", name, operation, seed, files(t, d, ""))
				}
			}
		}
	}
}
