package replication

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// Both copies are on the same computer here, so with a backup it also does the work of that.
func BenchmarkWrite(b *testing.B) {
	for _, hasBackup := range []bool{false, true} {
		b.Run(fmt.Sprintf("backup=%t", hasBackup), func(b *testing.B) {
			database := openDatabase(b, opendivdb.Config{EncryptionKey: mainKey})
			var backup *Backup
			if hasBackup {
				backup = followOverPort(b, database)
			}
			collection, number := database.Collection("Fruits"), 0
			for b.Loop() {
				if _, err := collection.Write(fmt.Sprint(number%1000), number); err != nil {
					b.Fatal(err)
				}
				number++
			}
			if hasBackup {
				b.StopTimer()
				waitForCopy(b, database, backup, fmt.Sprint((number-1)%1000))
			}
		})
	}
}

// BenchmarkArrival measures the time from a write on the main copy until the backup has the document.
func BenchmarkArrival(b *testing.B) {
	database := openDatabase(b, opendivdb.Config{EncryptionKey: mainKey})
	backup := followOverPort(b, database)
	changes := backup.Database().WatchChanges()
	defer changes.Stop()
	number := 0
	for b.Loop() {
		if _, err := database.Collection("Fruits").Write("apple", number); err != nil {
			b.Fatal(err)
		}
		if _, err := changes.Next(b.Context()); err != nil {
			b.Fatal(err)
		}
		number++
	}
}

// followOverPort starts a server and a backup that are connected through a real port, and waits until both copies are equal.
func followOverPort(b *testing.B, database *opendivdb.Database) *Backup {
	b.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Skip(err)
	}
	server := newServer(b, database)
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- server.Serve(ctx, listener) }()
	b.Cleanup(func() {
		cancel()
		if err := <-ended; err != nil {
			b.Error(err)
		}
	})
	backup, err := OpenBackup(opendivdb.Config{Path: b.TempDir(), EncryptionKey: backupKey}, listener.Addr().String(), testKey)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = backup.Close() })
	run(b, backup)
	for backup.Status().UpToDate.IsZero() {
		time.Sleep(time.Millisecond)
	}
	return backup
}

func waitForCopy(b *testing.B, database *opendivdb.Database, backup *Backup, id string) {
	b.Helper()
	want, err := database.Collection("Fruits").Document(id)
	if err != nil {
		b.Fatal(err)
	}
	for started := time.Now(); time.Since(started) < 10*time.Second; time.Sleep(time.Millisecond) {
		if got, err := backup.Database().Collection("Fruits").Document(id); err == nil && string(got.Data) == string(want.Data) {
			return
		}
	}
	b.Fatalf("the backup did not get the last document: %+v", backup.Status())
}
