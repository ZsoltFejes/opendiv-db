package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// follower is one call of Backup.Run. It does one thing at a time in the goroutine of that call.
type follower struct {
	*Backup
	client *client
	// source is the ID of the main copy.
	source string
	// session is the one that number belongs to, which is the number of the last change that is stored.
	session string
	number  uint64
	// comparison is nil while none is running, and the next one starts at nextComparison. compared says whether the backup had
	// every document at some time since number is known, so that following the changes keeps it complete.
	comparison     *comparison
	nextComparison time.Time
	compared       bool
	// behind says that the main copy had more changes than it sent last time, or that nobody has asked since connecting.
	behind bool
	// pause is the time before the next attempt if there is a problem now.
	pause time.Duration
}

// follow connects and copies until something does not work. It never returns nil.
func (f *follower) follow(ctx context.Context) error {
	source, position := f.replica.Position()
	answer, err := f.client.connect(ctx, position)
	if err != nil {
		return err
	}
	if err := checkMainCopy(source, answer); err != nil {
		return err
	}
	f.board.setConnected(true)
	f.source, f.behind = answer.Source, true
	if answer.Session != f.session {
		f.session = answer.Session
		f.startOver(answer.Last, time.Now())
	}
	// The first answer comes at once, so that Status soon says that all is well again. A request that waits also tells the server
	// that no comparison is running, so one must never wait during a comparison.
	wait := false
	for {
		if f.comparison == nil && !time.Now().Before(f.nextComparison) {
			f.comparison = newComparison(f)
		}
		if f.comparison != nil {
			if err := f.compare(ctx); err != nil {
				return err
			}
			wait = false
		}
		if err := f.followChanges(ctx, wait); err != nil {
			return err
		}
		wait = true
		f.pause = shortestPause
		f.board.setProblem(nil)
	}
}

// checkMainCopy returns ErrSafetyStop if the main copy is not the one that the backup followed before, or not in a later state.
// The backup may then have the only copy of some documents. source is empty for a new backup.
func checkMainCopy(source string, answer connectAnswer) error {
	const choices = "To keep the documents of the backup, make it the main copy with opendivdb.Promote. " +
		"To follow the main copy as it is now, move the folder of the backup away and start it with an empty one"
	switch {
	case source == "":
		return nil
	case answer.Source != source:
		return fmt.Errorf("%w: the main copy is not the database that was copied before. %s", ErrSafetyStop, choices)
	case !answer.Reached:
		return fmt.Errorf("%w: the main copy was restored to an earlier state than the backup has. %s", ErrSafetyStop, choices)
	}
	return nil
}

// startOver is called when changes before number may have been missed, which only a comparison can find.
func (f *follower) startOver(number uint64, nextComparison time.Time) {
	f.number, f.nextComparison = number, nextComparison
	f.comparison, f.compared = nil, false
}

// compare does one step of the comparison.
func (f *follower) compare(ctx context.Context) error {
	started := time.Now()
	if err := f.comparison.next(ctx); err != nil {
		return err
	}
	f.comparison.worked += time.Since(started)
	if f.comparison.next == nil {
		f.nextComparison = time.Now().Add(max(shortestInterval, intervalFactor*f.comparison.worked))
		f.comparison, f.compared = nil, true
	}
	return nil
}

// followChanges copies what changed on the main copy since the last time.
func (f *follower) followChanges(ctx context.Context, wait bool) error {
	answer, err := f.client.changes(ctx, f.number, wait)
	if err != nil {
		return err
	}
	// Without this, the backup would claim to be up to date although its folder is gone.
	if err := f.replica.Check(); err != nil {
		return err
	}
	if !answer.Known {
		// There are more changes than the main copy remembers. The pause lets it do its work first.
		f.startOver(answer.Last, time.Now().Add(time.Minute))
		return nil
	}
	if err := f.apply(ctx, answer.Items, answer.Position); err != nil {
		return err
	}
	f.number, f.behind = answer.Last, answer.More
	if f.compared && !answer.More {
		f.board.setUpToDate()
	}
	return nil
}

// apply makes the backup equal to items that the main copy sent at position.
func (f *follower) apply(ctx context.Context, items []item, position opendivdb.Position) error {
	if len(items) == 0 {
		return nil
	}
	if err := f.replica.Follow(f.source, position); err != nil {
		return err
	}
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.applyItem(ctx, item); err != nil {
			return err
		}
	}
	return nil
}

// applyItem returns an error if nothing can be copied at the moment. A problem of only this document is reported in the status.
func (f *follower) applyItem(ctx context.Context, item item) error {
	name := opendivdb.DocumentName{Collection: item.Collection, ID: item.ID}
	switch item.State {
	case exists:
		return f.store(ctx, name, item.document())
	case deleted:
		return f.remove(name)
	case unreadable:
		f.board.reportNotCopied(name, errors.New(item.Problem))
		return nil
	}
	return fmt.Errorf("%w: a document has the unknown state %d", ErrIncompatible, item.State)
}

func (f *follower) remove(name opendivdb.DocumentName) error {
	// A document with a name that is not possible here was never stored.
	if err := f.replica.Remove(name.Collection, name.ID); err != nil && !errors.Is(err, opendivdb.ErrInvalidName) {
		return err
	}
	f.board.reportSame(name)
	if f.comparison != nil {
		f.comparison.removed(name)
	}
	return nil
}

func (f *follower) store(ctx context.Context, name opendivdb.DocumentName, document opendivdb.Document) error {
	err := f.replica.Store(document)
	if occupied, found := errors.AsType[*opendivdb.OccupiedError](err); found {
		var free bool
		if free, err = f.makeRoom(ctx, name, occupied); err != nil {
			return err
		}
		err = occupied
		if free {
			err = f.replica.Store(document)
		}
	}
	_, isOccupied := errors.AsType[*opendivdb.OccupiedError](err)
	_, isUnwritable := errors.AsType[*json.MarshalerError](err) // For example a time in the year 10000, which can only be read.
	if isOccupied || isUnwritable || errors.Is(err, opendivdb.ErrInvalidName) {
		f.board.reportNotCopied(name, err)
		return nil
	}
	if err != nil {
		return err
	}
	f.board.reportSame(name)
	if f.comparison != nil {
		f.comparison.stored(document)
	}
	return nil
}

// makeRoom removes the document that is in the place of another one if the main copy does not have it any more. The notice of
// its deletion can come later than the one of the new document.
func (f *follower) makeRoom(ctx context.Context, name opendivdb.DocumentName, occupied *opendivdb.OccupiedError) (free bool, err error) {
	other := opendivdb.DocumentName{Collection: occupied.Collection, ID: occupied.ID}
	if other.ID == "" || other == name {
		return false, nil // It is not a document.
	}
	answer, err := f.client.fetch(ctx, []wantedDocument{{Collection: other.Collection, FileName: other.ID, ID: other.ID}})
	if err != nil {
		return false, err
	}
	if answer.Items[0].State != deleted {
		return false, nil
	}
	return true, f.remove(other)
}
