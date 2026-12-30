package opendivdb_test

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
)

// hangingDisk does not answer when somebody looks into one folder, like a network volume whose server is away.
type hangingDisk struct {
	disk.System
	place   string
	isAway  atomic.Bool
	waiting chan struct{}
	back    chan struct{}
}

func (d *hangingDisk) Entries(path string) ([]disk.Entry, error) {
	if path == d.place && d.isAway.Load() {
		select {
		case d.waiting <- struct{}{}:
		default:
		}
		<-d.back
	}
	return d.System.Entries(path)
}

// While a volume does not answer, neither the server for backups nor Close can end. Whoever waits for a backup gets an answer in time, and a
// program that closes the database under the server loses nothing.
func TestVolumeThatDoesNotAnswer(t *testing.T) {
	path := t.TempDir()
	if err := os.Mkdir(filepath.Join(path, "Slow"), 0o700); err != nil {
		t.Fatal(err)
	}
	volume := &hangingDisk{place: filepath.Join(path, "Slow"), waiting: make(chan struct{}, 1), back: make(chan struct{})}
	database, err := opendivdb.OpenOnDisk(volume, opendivdb.Config{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	copying, err := replication.NewServer(database, rand.Text())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	served, closed := make(chan error, 1), make(chan error, 1)
	go func() { served <- copying.Serve(ctx, listener) }()
	for !isServing(copying) {
		time.Sleep(time.Millisecond)
	}

	volume.isAway.Store(true)
	limited, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if err := copying.WaitForBackup(limited); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "has not looked for all collections") {
		t.Errorf("WaitForBackup returned %v", err)
	}
	<-volume.waiting
	if _, err := database.Collection("Fruits").Write("apple", 1); err != nil {
		t.Errorf("the other collections cannot be used: %v", err)
	}
	stop()
	go func() { closed <- database.Close() }()
	select {
	case err := <-served:
		t.Errorf("Serve returned %v while the disk did not answer", err)
	case err := <-closed:
		t.Errorf("Close returned %v while the disk did not answer", err)
	case <-time.After(300 * time.Millisecond):
	}

	volume.isAway.Store(false)
	close(volume.back)
	if err := errors.Join(<-served, <-closed); err != nil {
		t.Errorf("after the volume was back: %v", err)
	}
	again, err := opendivdb.Open(opendivdb.Config{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := again.Collection("Fruits").Document("apple"); err != nil {
		t.Error(err)
	}
	if err := again.Close(); err != nil {
		t.Error(err)
	}
}

// isServing reports whether WaitForBackup finds a running server.
func isServing(server *replication.Server) bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	return errors.Is(server.WaitForBackup(ctx), context.DeadlineExceeded)
}
