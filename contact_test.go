package opendivdb_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
)

const longestAbsence = 30 * day

func noteContact(t testing.TB, replica *opendivdb.Replica) {
	t.Helper()
	if err := replica.NoteContact(); err != nil {
		t.Fatalf("NoteContact: %v", err)
	}
}

func saveContact(t testing.TB, replica *opendivdb.Replica) {
	t.Helper()
	if err := replica.SaveContact(); err != nil {
		t.Fatalf("SaveContact: %v", err)
	}
}

// identityFileOf returns the content and time of the file.
func identityFileOf(t testing.TB, config opendivdb.Config) string {
	t.Helper()
	return contents(t, config.Path)[filepath.Join(config.Path, identity.FileName)]
}

// expectOutdated expects that neither the replica nor a later one can follow the main copy, and that this changes nothing.
func expectOutdated(t testing.TB, replica *opendivdb.Replica, config opendivdb.Config, days string) *opendivdb.Replica {
	t.Helper()
	before := identityFileOf(t, config)
	for range 2 {
		for name, check := range map[string]func() error{"CheckContact": replica.CheckContact, "NoteContact": replica.NoteContact} {
			err := check()
			if !errors.Is(err, opendivdb.ErrOutdated) || !strings.Contains(err.Error(), "more than "+days+" days ago") {
				t.Fatalf("%s returned %v, want ErrOutdated with %s days", name, err, days)
			}
			if !strings.Contains(err.Error(), "clock of this computer") {
				t.Errorf("%s does not ask to check the clock: %v", name, err)
			}
			if strings.Contains(err.Error(), config.Path) {
				t.Errorf("%s has a path in its error: %v", name, err)
			}
		}
		saveContact(t, replica)
		replica = openReplicaAgain(t, replica, config)
	}
	if identityFileOf(t, config) != before {
		t.Error("the identity file changed")
	}
	return replica
}

func TestOutdatedReplica(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		replica := openReplica(t, config)
		for range 3 {
			noteContact(t, replica)
			time.Sleep(longestAbsence)
			if err := replica.CheckContact(); err != nil {
				t.Errorf("after exactly 30 days, CheckContact returned %v", err)
			}
			replica = openReplicaAgain(t, replica, config)
		}
		noteContact(t, replica)
		time.Sleep(longestAbsence + time.Second)
		replica = expectOutdated(t, replica, config, "30")
		time.Sleep(5 * day)
		expectOutdated(t, replica, config, "35")
	})
}

// Contacts are frequent, so not each of them can be written to the drive.
func TestContactIsRarelyWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		replica := openReplica(t, config)
		written := func() string { return identityFileOf(t, config) }
		noteContact(t, replica)
		before, writes := written(), 0
		for range 10 * 60 {
			time.Sleep(time.Minute)
			noteContact(t, replica)
			if after := written(); after != before {
				before = after
				writes++
			}
		}
		if writes != 10 {
			t.Errorf("the contacts of 10 hours were written %d times", writes)
		}
		time.Sleep(59 * time.Minute)
		noteContact(t, replica)
		if written() != before {
			t.Error("a contact was written after less than an hour")
		}
		saveContact(t, replica)
		time.Sleep(longestAbsence)
		replica = openReplicaAgain(t, replica, config)
		if err := replica.CheckContact(); err != nil {
			t.Errorf("the last contact was not saved: %v", err)
		}
		time.Sleep(time.Second)
		if err := replica.CheckContact(); !errors.Is(err, opendivdb.ErrOutdated) {
			t.Errorf("CheckContact returned %v, want ErrOutdated", err)
		}
	})
}

// Each bubble begins at the same time, so the clock is set back between both.
func TestClockIsSetBack(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(1000 * day)
		replica := openReplica(t, config)
		noteContact(t, replica)
		closeNow(t, replica)
	})
	synctest.Test(t, func(t *testing.T) {
		replica := openReplica(t, config)
		time.Sleep(2 * longestAbsence)
		if err := replica.CheckContact(); err != nil {
			t.Errorf("with a last contact in the future, CheckContact returned %v", err)
		}
		noteContact(t, replica)
		replica = openReplicaAgain(t, replica, config)
		time.Sleep(longestAbsence + time.Second)
		expectOutdated(t, replica, config, "30")
	})
}

// A drive that is full or away must not end copying. The time is written as soon as that is possible again.
func TestContactCannotBeWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		replica := openReplica(t, config)
		noteContact(t, replica)
		path := filepath.Join(config.Path, identity.FileName)
		away := path + "-away"
		if err := os.Rename(path, away); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * day)
		noteContact(t, replica)
		if err := replica.SaveContact(); !errors.Is(err, opendivdb.ErrIdentity) {
			t.Errorf("SaveContact returned %v, want ErrIdentity", err)
		}
		time.Sleep(20 * day)
		if err := replica.CheckContact(); err != nil {
			t.Errorf("the contact that was not written does not count: %v", err)
		}
		if err := os.Rename(away, path); err != nil {
			t.Fatal(err)
		}
		noteContact(t, replica)
		time.Sleep(20 * day)
		if err := openReplicaAgain(t, replica, config).CheckContact(); err != nil {
			t.Errorf("the contact was not written later: %v", err)
		}
	})
}

// Whether old data is of use is the decision of whoever promotes it.
func TestPromoteOutdatedReplica(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := opendivdb.Config{Path: t.TempDir()}
		replica := openReplica(t, config)
		noteContact(t, replica)
		apple := newDocument("Fruits", "apple", "1")
		store(t, replica, apple)
		time.Sleep(10 * longestAbsence)
		replica = expectOutdated(t, replica, config, "300")
		closeNow(t, replica)
		promotion, err := opendivdb.Promote(config.Path)
		if err != nil || len(promotion.Deleted)+len(promotion.Missing)+len(promotion.Kept)+len(promotion.Blocked)+len(promotion.NotHere) != 0 {
			t.Fatalf("Promote returned %+v, %v", promotion, err)
		}
		file, err := identity.Load(config.Path)
		if err != nil || !file.State().LastContact.IsZero() {
			t.Errorf("the new main copy has the state %+v, %v", file.State(), err)
		}
		database := open(t, config)
		expectDocument(t, database, apple)
		write(t, database.Collection("Fruits"), "pear", 2)
		openSource(t, database)
	})
}
