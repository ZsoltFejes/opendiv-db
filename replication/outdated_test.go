package replication

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const longestAbsence = 30 * 24 * time.Hour

// expectOutdated expects that the backup refuses to run, also after a new start, and changes nothing.
func (p *pair) expectOutdated(t testing.TB, documents int) {
	t.Helper()
	for range 2 {
		started := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if err := p.backup.Run(ctx); !errors.Is(err, opendivdb.ErrOutdated) || time.Since(started) != 0 {
			t.Errorf("Run returned %v after %v, want ErrOutdated at once", err, time.Since(started))
		}
		if status := p.backup.Status(); !errors.Is(status.Problem, opendivdb.ErrOutdated) || status.Connected {
			t.Errorf("the status is %+v", status)
		}
		if found, err := p.backup.Database().Collection("Fruits").Documents(); err != nil || len(found) != documents {
			t.Errorf("the backup has %d documents, %v, want %d", len(found), err, documents)
		}
		p.whileBackupIsClosed(t, func() {})
	}
}

func TestBackupIsAwayForLong(t *testing.T) {
	for name, test := range map[string]struct {
		absence    time.Duration
		isOutdated bool
	}{
		"just short enough": {longestAbsence - longestWait, false}, // The last answer came at most that long before the end.
		"just too long":     {longestAbsence + time.Second, true},
		"far too long":      {20 * longestAbsence, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 20)
				stopServer, stopBackup := both.start(t)
				time.Sleep(59 * time.Minute) // The last contact was not written, unless the end of Run does that.
				stopBoth(t, stopServer, stopBackup)
				if err := errors.Join(both.database.Close(), both.backup.Close()); err != nil {
					t.Fatal(err)
				}
				time.Sleep(test.absence)
				both.openAgain(t)
				both.backup = both.connection.backup(t, opendivdb.Config{Path: both.backupFolder}, testKey)
				remove(t, both.database, "Fruits", "003")
				both.connection.start(t, both.server)
				if test.isOutdated {
					both.expectOutdated(t, 20)
					return
				}
				run(t, both.backup)
				synctest.Wait()
				both.expectSame(t)
			})
		})
	}
}

// The main copy can also be away while the backup runs all the time.
func TestOutdatedWithoutConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stop := both.connection.start(t, both.server)
		ended := make(chan error, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 2*longestAbsence)
		defer cancel()
		go func() { ended <- both.backup.Run(ctx) }()
		synctest.Wait()
		if err := errors.Join(stop(), both.database.Close()); err != nil {
			t.Fatal(err)
		}
		lost := time.Now()
		if err := <-ended; !errors.Is(err, opendivdb.ErrOutdated) {
			t.Errorf("Run returned %v, want ErrOutdated", err)
		}
		if after := time.Since(lost); after <= longestAbsence || after > longestAbsence+2*longestPause {
			t.Errorf("Run ended after %v", after)
		}
		both.openAgain(t)
		both.connection.start(t, both.server)
		both.whileBackupIsClosed(t, func() {})
		both.expectOutdated(t, 20)
	})
}

// If the computer of the backup slept, the next answer comes without another attempt to connect. Nothing in it may count.
func TestOutdatedBeforeAnAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		steps := both.steps(t)
		steps.client.noteContact = both.backup.replica.NoteContact
		steps.until(t, never)
		steps.comparison, steps.nextComparison = nil, time.Now().Add(100*longestAbsence)
		time.Sleep(longestAbsence + time.Minute)
		write(t, both.database, "Fruits", "000", "changed")
		deleteCollection(t, both.database, "Herbs")
		for range 2 {
			if _, err := steps.turn(t.Context(), false); !errors.Is(err, opendivdb.ErrOutdated) {
				t.Errorf("the turn returned %v, want ErrOutdated", err)
			}
		}
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 21 || contents["Fruits/000"] == contentsOf(t, both.database)["Fruits/000"] {
			t.Errorf("the backup has %v", contents)
		}
	})
}

// Another database that answers says nothing about how old the backup is.
func TestSafetyStopIsNoContact(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, stopBackup := both.start(t)
		stopBoth(t, stopServer, stopBackup)
		time.Sleep(20 * 24 * time.Hour)
		stop := both.connection.start(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		if err := both.backup.Run(t.Context()); !errors.Is(err, ErrSafetyStop) {
			t.Errorf("Run returned %v, want ErrSafetyStop", err)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * 24 * time.Hour)
		both.connection.start(t, both.server)
		both.expectOutdated(t, 20)
	})
}

// A backup that never reached a main copy has nothing that could be outdated.
func TestBackupWithoutAnyContact(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		ctx, cancel := context.WithTimeout(t.Context(), longestAbsence+time.Hour)
		defer cancel()
		if err := both.backup.Run(ctx); err != nil {
			t.Errorf("Run returned %v", err)
		}
		write(t, both.database, "Fruits", "apple", 1)
		both.start(t)
		both.expectSame(t)
	})
}
