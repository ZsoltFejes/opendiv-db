package opendivdb

import (
	"fmt"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
)

const (
	// longestAbsence is for how long a replica can be without contact. After that, too much can have happened that it never heard of.
	longestAbsence = 30 * 24 * time.Hour
	// contactInterval is the time between two notes about contacts on the drive.
	contactInterval = time.Hour
)

// CheckContact returns ErrOutdated if the last contact with the main copy was more than 30 days ago, by the clock of this computer. Then the
// replica must not follow the main copy any more. A replica that never had contact is not outdated, and a contact in the future counts as
// one that was just now.
func (r *Replica) CheckContact() error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.checkContact(time.Now())
}

// checkContact is called with the mutex held.
func (r *Replica) checkContact(now time.Time) error {
	absence := now.Round(0).Sub(r.lastContact) // Without Round, the time in which the computer slept would not count.
	if r.lastContact.IsZero() || absence <= longestAbsence {
		return nil
	}
	return fmt.Errorf("%w: the last contact was more than %d days ago, and the limit is %d days. Check first that the "+
		"clock of this computer is right and that the main copy is healthy. Then move the data of the backup away and start it again, so "+
		"that it gets a fresh copy",
		ErrOutdated, absence/(24*time.Hour), longestAbsence/(24*time.Hour))
}

// NoteContact records that the main copy has answered just now. If the replica was outdated already, it returns ErrOutdated and records
// nothing, so that must be called before anything of the answer is used.
//
// The time is written to the drive only once an hour, and by SaveContact. It is no error if that is not possible, because nothing depends on
// it as long as the replica is open. The next call tries it again.
func (r *Replica) NoteContact() error {
	now := time.Now()
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if err := r.checkContact(now); err != nil {
		return err
	}
	r.lastContact = now.Round(0).UTC()
	if sinceSaved := r.lastContact.Sub(r.savedContact); sinceSaved < 0 || sinceSaved >= contactInterval {
		_ = r.saveContact()
	}
	return nil
}

// SaveContact writes the time of the last contact to the drive. It must be called when the replica stops following the main copy.
func (r *Replica) SaveContact() error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.saveContact()
}

// saveContact is called with the mutex held.
func (r *Replica) saveContact() error {
	if r.savedContact.Equal(r.lastContact) {
		return nil
	}
	end, err := r.database.repository.beginInPlace()
	if err != nil {
		return err
	}
	defer end()
	if err := r.identity.Change(func(state *identity.State) { state.LastContact = r.lastContact }); err != nil {
		return identityError(err)
	}
	r.savedContact = r.lastContact
	return nil
}
