package replication

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"syscall"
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
	// Without this, nobody would notice as long as the main copy cannot be reached.
	if err := f.replica.Check(); err != nil {
		return err
	}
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
	if _, err := f.skipRefusing(); err != nil {
		return err
	}
	if !answer.Known {
		// There are more changes than the main copy remembers, or a collection arrived there. The pause lets it do its work first.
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
		if err := f.applyItem(item); err != nil {
			return err
		}
	}
	return nil
}

// applyItem returns an error if nothing can be copied at the moment. A problem of only this document is reported in the status.
func (f *follower) applyItem(item item) error {
	name := opendivdb.DocumentName{Collection: item.Collection, ID: item.ID}
	switch item.State {
	case exists:
		return f.store(name, item.document())
	case deleted, withoutCollection:
		// Without its collection, a document is only in the list of changes if somebody called Delete. A comparison must not come here with
		// it, because nobody did that there.
		return f.remove(name)
	case unreadable:
		f.reportDamage(name, item.Problem)
		return nil
	}
	return fmt.Errorf("%w: a document has the unknown state %d", ErrIncompatible, item.State)
}

// reportDamage reports that the main copy cannot read a document. If a whole part of the collection is damaged, that is reported instead,
// so that there is one entry in the status for all of its documents.
func (f *follower) reportDamage(name opendivdb.DocumentName, found problem) {
	reason := found.inCollection(name.Collection)
	about := aboutDocument(name)
	damage, isDamage := errors.AsType[*opendivdb.DamageError](reason)
	if isDamage {
		about = aboutDamage(damage, false)
	}
	if f.comparison != nil {
		if isDamage && damage.ID == "" {
			f.comparison.repairs.unreadable = append(f.comparison.repairs.unreadable, damage)
		} else {
			f.comparison.repairs.doubt(name)
		}
	}
	f.board.reportNotCopied(about, reason)
}

// reportOwnDamage reports that the backup cannot read a part of a collection.
func (f *follower) reportOwnDamage(damage *opendivdb.DamageError) {
	f.board.reportNotCopied(aboutDamage(damage, true), fmt.Errorf("in the backup: %w", damage))
}

// settle ends the damage of a part of the backup that has every document again. If that is not possible, the damage is still reported, and the
// next comparison tries again.
func (f *follower) settle(part *opendivdb.DamageError) error {
	err := f.replica.Settle(part)
	left, isDamage := errors.AsType[*opendivdb.DamageError](err)
	switch {
	case err == nil:
		f.board.reportRepaired(part)
	case errors.Is(err, opendivdb.ErrIdentity) || errors.Is(err, opendivdb.ErrClosed):
		return err
	case isDamage:
		f.reportOwnDamage(left)
	default: // Everything else goes on, also if there is no space for this.
		f.board.reportNotCopied(aboutRepair(part.Collection), fmt.Errorf("in the backup: a damaged part of the collection could not be repaired: %w", err))
	}
	return nil
}

func (f *follower) remove(name opendivdb.DocumentName) error {
	// A document with a name that is not possible here was never stored.
	if err := f.replica.Remove(name.Collection, name.ID); err != nil && !errors.Is(err, opendivdb.ErrInvalidName) {
		return f.reportUnchanged(name, err)
	}
	f.board.reportSame(name)
	if f.comparison != nil {
		f.comparison.removed(name)
	}
	return nil
}

func (f *follower) store(name opendivdb.DocumentName, document opendivdb.Document) error {
	if err := f.replica.Store(document); err != nil {
		return f.reportUnchanged(name, err)
	}
	f.board.reportSame(name)
	if f.comparison != nil {
		f.comparison.stored(document)
	}
	return nil
}

// skipRefusing reports the collections of the backup that refuse all changes after a failed flush, and returns their names. Their last
// changes can still get lost, so the backup must not say that it is up to date without this, although no change has returned an error.
func (f *follower) skipRefusing() (names []string, err error) {
	refusals, err := f.replica.Refusals()
	if err != nil {
		return nil, err
	}
	for _, refusal := range refusals {
		f.skip(refusal.Name, fmt.Errorf("in the backup: nothing can be changed until the backup is started again, because flushing failed: %w", refusal.Err))
		names = append(names, refusal.Name)
	}
	return names, nil
}

// reportUnchanged reports an error that keeps the backup from changing a document, if others can be changed nevertheless. Otherwise it
// returns the error. A full drive keeps everything from being changed, but only until there is space again. If the collection refuses
// changes because the drive was full, waiting does not help.
func (f *follower) reportUnchanged(name opendivdb.DocumentName, err error) error {
	if errors.Is(err, opendivdb.ErrIdentity) || errors.Is(err, opendivdb.ErrClosed) {
		return err
	}
	refusing, refusalErr := f.skipRefusing()
	if refusalErr != nil {
		return refusalErr
	}
	if f.comparison != nil {
		f.comparison.repairs.doubt(name)
	}
	damage, isDamage := errors.AsType[*opendivdb.DamageError](err)
	isFull := errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
	switch {
	case slices.Contains(refusing, name.Collection):
		return nil
	case isFull:
		return err
	case isDamage:
		f.board.reportNotCopied(aboutDamage(damage, true), fmt.Errorf("in the backup: %w", err))
	case errors.Is(err, opendivdb.ErrInvalidName):
		f.board.reportNotCopied(aboutDocument(name), err)
	case errors.Is(err, opendivdb.ErrUnavailable):
		f.skip(name.Collection, fmt.Errorf("in the backup: %w", err))
	default:
		return err
	}
	return nil
}

// skip reports that a collection cannot be copied. A running comparison must not go on with it.
func (f *follower) skip(collection string, reason error) {
	if f.comparison != nil {
		f.comparison.skip(collection, reason)
		return
	}
	f.board.reportNotCopied(aboutCollection(collection), reason)
}
