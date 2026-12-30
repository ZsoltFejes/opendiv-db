package replication

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// errUnknownSession reports that the server was started again since the backup connected, so that its numbers mean nothing now.
var errUnknownSession = errors.New("the main copy was started again")

// session answers the requests of all backups during one run of a Server. Each answer is read first and then checked against
// the identity file, so that an empty folder in the place of the database is never taken for a database without documents.
type session struct {
	*Server
	id string
	// ended is closed when the server ends.
	ended <-chan struct{}
	// collected has the changes that are not in the changeLog yet.
	collected *opendivdb.Changes
	changeLog *changeLog
	arrivals  *arrivals
	// looks is for whoever wants to know that the server has looked for collections that arrived. What comes from it is closed after that.
	looks chan chan struct{}
}

// lookForCollections finds collections that nobody could use when the database was opened, for example because a volume was not there. It does
// so again and again until ctx ends, because perhaps nobody else asks for them. The database announces what it finds. A volume that does not
// answer can keep it from ending.
func (s *session) lookForCollections(ctx context.Context) {
	ticker := time.NewTicker(lookInterval)
	defer ticker.Stop()
	for {
		var looked chan struct{}
		select {
		case <-ticker.C:
		case looked = <-s.looks:
		case <-ctx.Done():
			return
		}
		_ = s.source.LookForCollections() // An error means that the database is closed, which others notice.
		if looked != nil {
			close(looked)
		}
	}
}

// waitForLook returns nil after the server has looked for collections once more.
func (s *session) waitForLook(ctx context.Context) error {
	looked := make(chan struct{})
	asking, done := s.looks, (chan struct{})(nil)
	for {
		select {
		case asking <- looked:
			asking, done = nil, looked
		case <-done:
			return nil
		case <-s.ended:
			return errServerEnded
		case <-ctx.Done():
			return fmt.Errorf("the server has not looked for all collections yet: %w", ctx.Err())
		}
	}
}

// waitForBackup is the part of WaitForBackup that belongs to one run of the server.
func (s *session) waitForBackup(ctx context.Context) error {
	if err := s.waitForLook(ctx); err != nil {
		return err
	}
	err := s.collected.Drained(ctx)
	if errors.Is(err, opendivdb.ErrSubscriptionClosed) {
		return errServerEnded
	}
	if errors.Is(err, opendivdb.ErrClosed) {
		return err
	}
	if err != nil {
		return fmt.Errorf("the server has not looked at the latest changes yet: %w", err)
	}
	marks, _, err := s.source.MarksRevision()
	if err != nil {
		return err
	}
	number, release := s.changeLog.hold()
	defer release()
	return s.arrivals.wait(ctx, s.ended, progress{changes: number, marks: marks})
}

func (s *session) handler() http.Handler {
	handler := http.NewServeMux()
	handler.Handle("POST "+connectPath, answerWith(s, s.connect))
	handler.Handle("POST "+marksPath, answerWith(s, s.marks))
	handler.Handle("POST "+changesPath, answerWith(s, s.changes))
	handler.Handle("POST "+collectionsPath, answerWith(s, s.collections))
	handler.Handle("POST "+listPath, answerWith(s, s.list))
	handler.Handle("POST "+fetchPath, answerWith(s, s.fetch))
	return handler
}

func answerWith[Request, Answer any](s *session, answer func(ctx context.Context, request Request) (Answer, error)) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, received *http.Request) {
		var request Request
		if err := readMessage(http.MaxBytesReader(writer, received.Body, s.limits.requestBytes), &request); err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
		answered, err := answer(received.Context(), request)
		switch {
		case errors.Is(err, errUnknownSession):
			http.Error(writer, err.Error(), http.StatusConflict)
		case err != nil:
			http.Error(writer, err.Error(), http.StatusServiceUnavailable)
		default:
			// An error means that the connection is broken, which the backup notices itself.
			_ = writeMessage(writer, answered)
		}
	})
}

func (s *session) connect(ctx context.Context, request connectRequest) (connectAnswer, error) {
	if err := s.source.Check(); err != nil {
		return connectAnswer{}, err
	}
	s.arrivals.connect(askingBackupOf(ctx))
	return connectAnswer{
		Source:  s.source.ID(),
		Reached: s.source.Reached(request.Position),
		Session: s.id,
		Last:    s.changeLog.latest(),
	}, nil
}

// marks tells what happened to the collections. A request for it says nothing about whether the backup compares.
func (s *session) marks(_ context.Context, request marksRequest) (marksAnswer, error) {
	if request.Session != s.id {
		return marksAnswer{}, errUnknownSession
	}
	marks, revision, err := s.source.Marks()
	if err != nil {
		return marksAnswer{}, err
	}
	answer := marksAnswer{Revision: revision, Marks: marks}
	answer.Position, err = s.finish(request.IsNew)
	return answer, err
}

// whileMarkIsKnown calls read with the mark of a collection, and reports whether the mark is newer than the known revision, before or after it.
// Then nothing that was read can be used.
func (s *session) whileMarkIsKnown(collection string, known uint64, read func(mark opendivdb.CollectionMark) error) (isNewer bool, err error) {
	mark, revision, err := s.source.Mark(collection)
	if err != nil || revision > known {
		return err == nil, err
	}
	readErr := read(mark)
	if _, revision, err = s.source.Mark(collection); err != nil || revision > known {
		return err == nil, err // Whatever went wrong while reading can be because of that.
	}
	return false, readErr
}

func (s *session) changes(ctx context.Context, request changesRequest) (changesAnswer, error) {
	if request.Session != s.id {
		return changesAnswer{}, errUnknownSession
	}
	revision, renewed, err := s.source.MarksRevision()
	if err != nil {
		return changesAnswer{}, err
	}
	changed := s.changeLog.changed()
	changes, more, known := s.changeLog.after(request.After, s.limits.answerDocuments)
	backup := askingBackupOf(ctx)
	s.arrivals.ask(backup, request, known)
	if known && len(changes) == 0 && request.Wait && revision <= request.Marks {
		waited := time.NewTimer(longestWait)
		defer waited.Stop()
		select {
		case <-changed:
		case <-renewed:
		case <-waited.C:
		case <-ctx.Done():
			return changesAnswer{}, ctx.Err()
		}
		changes, more, known = s.changeLog.after(request.After, s.limits.answerDocuments)
		s.arrivals.ask(backup, request, known)
	}
	answer := changesAnswer{Known: known, Last: request.After, More: more}
	if !known {
		answer.Last = s.changeLog.latest()
	}
	size := 0
	for _, change := range changes {
		if size >= s.limits.answerBytes {
			answer.More = true
			break
		}
		item, isNewer, err := s.currentItem(change.DocumentName, request.Marks)
		if err != nil {
			return changesAnswer{}, err
		}
		if isNewer {
			answer.More = true // The next request comes with the new mark, and goes on here.
			break
		}
		answer.Items = append(answer.Items, item)
		size += len(item.Data)
		answer.Last = change.number
	}
	if revision, _, err = s.source.MarksRevision(); err != nil {
		return changesAnswer{}, err
	}
	answer.NeedsMarks = revision > request.Marks
	answer.Position, err = s.finish(len(answer.Items) > 0)
	return answer, err
}

// currentItem returns what the main copy has under a name now, or that the collection has a newer mark than those of the known revision.
func (s *session) currentItem(name opendivdb.DocumentName, known uint64) (current item, isNewer bool, err error) {
	isNewer, err = s.whileMarkIsKnown(name.Collection, known, func(mark opendivdb.CollectionMark) (err error) {
		switch mark.State {
		case opendivdb.MarkDeleted, opendivdb.MarkRemoving, opendivdb.MarkGone:
			current = itemInDeletedCollection(name.Collection, name.ID)
			return nil
		}
		collection := s.database.Collection(name.Collection)
		current, err = itemFrom(name, collection.Check, collection.Document)
		return err
	})
	return current, isNewer, err
}

// itemFrom returns what read finds in a collection, for which check says whether it can be used. It says that a document is deleted only if
// that is certain, because the backup then deletes it too: ErrNotFound means that nobody wrote it or that it was deleted, as long as the
// collection was there all the time. The volume of a collection can arrive or disappear at any moment. Everything else that keeps the
// document from being read says nothing about whether it exists. It returns an error if that is the case for all documents.
func itemFrom(name opendivdb.DocumentName, check func() error, read func(id string) (opendivdb.Document, error)) (item, error) {
	before := check()
	document, err := read(name.ID)
	if errors.Is(err, opendivdb.ErrNotFound) {
		switch err = errors.Join(before, check()); {
		case err == nil:
			return deletedItem(name.Collection, name.ID), nil
		case errors.Is(err, opendivdb.ErrNotFound) && !errors.Is(err, opendivdb.ErrClosed):
			return itemWithoutCollection(name.Collection, name.ID), nil
		}
	}
	switch {
	case errors.Is(err, opendivdb.ErrClosed):
		return item{}, err
	case errors.Is(err, opendivdb.ErrCollectionDeleted):
		return itemInDeletedCollection(name.Collection, name.ID), nil
	case err != nil:
		return unreadableItem(name.Collection, name.ID, err), nil
	}
	return documentItem(document), nil
}

func (s *session) collections(ctx context.Context, request collectionsRequest) (collectionsAnswer, error) {
	if request.Session != s.id {
		return collectionsAnswer{}, errUnknownSession
	}
	s.arrivals.compare(askingBackupOf(ctx))
	collections, err := s.database.Collections()
	if err != nil {
		return collectionsAnswer{}, err
	}
	// Marks only become newer, so it is enough to look after the names were read.
	revision, _, err := s.source.MarksRevision()
	if err != nil || revision > request.Marks {
		return collectionsAnswer{NeedsMarks: err == nil}, err
	}
	var answer collectionsAnswer
	for _, collection := range collections {
		answer.Names = append(answer.Names, collection.Name)
	}
	return answer, s.source.Check()
}

func (s *session) list(ctx context.Context, request listRequest) (listAnswer, error) {
	if request.Session != s.id {
		return listAnswer{}, errUnknownSession
	}
	s.arrivals.compare(askingBackupOf(ctx))
	var answer listAnswer
	isNewer, err := s.whileMarkIsKnown(request.Collection, request.Marks, func(opendivdb.CollectionMark) (err error) {
		answer, err = s.listAfter(ctx, request.Collection, request.After)
		return err
	})
	if isNewer || err != nil {
		return listAnswer{NeedsMarks: isNewer}, err
	}
	answer.Count = len(answer.Entries) + len(answer.Damage)
	return answer, s.source.Check()
}

// listAfter lists a collection from a place on.
func (s *session) listAfter(ctx context.Context, name string, after opendivdb.Place) (listAnswer, error) {
	collection := s.database.Collection(name)
	err := collection.Check()
	if errors.Is(err, opendivdb.ErrNotFound) {
		return listAnswer{After: after, Through: after, IsGone: true}, nil
	}
	if err != nil {
		return unlisted(after, err)
	}
	return s.listDocuments(ctx, after, collection.AllAfter(after))
}

// unlisted returns the answer about a collection that cannot be read, or an error if the reason is not only about this collection. Whatever
// was listed before the reason came up is left out, because nobody must take it for the whole list.
func unlisted(after opendivdb.Place, reason error) (listAnswer, error) {
	if errors.Is(reason, opendivdb.ErrClosed) {
		return listAnswer{}, reason
	}
	isMissing := errors.Is(reason, opendivdb.ErrCollectionMissing)
	return listAnswer{After: after, Through: after, Problem: reason.Error(), IsMissing: isMissing}, nil
}

// listDocuments lists documents, which are those of a collection behind a place, until the answer is full. The answer has End only if there
// was no error except damages: the backup asks for what it has and is in no list, and may remove it.
func (s *session) listDocuments(ctx context.Context, after opendivdb.Place, documents iter.Seq2[opendivdb.Document, error]) (listAnswer, error) {
	answer := listAnswer{After: after, Through: after}
	var started time.Time
	count := 0
	for document, err := range documents {
		if ctx.Err() != nil {
			return listAnswer{}, ctx.Err()
		}
		damage, isDamage := errors.AsType[*opendivdb.DamageError](err)
		if err != nil && !isDamage {
			return unlisted(after, err)
		}
		if isDamage && damage.ID == "" {
			answer.Damage = append(answer.Damage, problemOf(err))
			continue
		}
		// The time starts with the first document, because finding those of a large collection can take longer. Each answer has one, so that
		// the next one starts behind it.
		if count == 0 {
			started = time.Now()
		} else if count == s.limits.listNames || time.Since(started) > s.limits.listTime {
			return answer, nil
		}
		count++
		if isDamage {
			answer.Damage = append(answer.Damage, problemOf(err))
			answer.Through = opendivdb.PlaceOf(damage.ID)
			continue
		}
		answer.Entries = append(answer.Entries, listEntry{ID: document.ID, Fingerprint: fingerprint(document)})
		answer.Through = opendivdb.PlaceOf(document.ID)
	}
	answer.End = true
	return answer, nil
}

func (s *session) fetch(_ context.Context, request fetchRequest) (fetchAnswer, error) {
	if request.Session != s.id {
		return fetchAnswer{}, errUnknownSession
	}
	if len(request.Wanted) > mostWanted {
		return fetchAnswer{}, fmt.Errorf("a request can be for %d documents at most, and this one is for %d", mostWanted, len(request.Wanted))
	}
	var answer fetchAnswer
	size := 0
	for _, wanted := range request.Wanted {
		if len(answer.Items) == s.limits.answerDocuments || size >= s.limits.answerBytes {
			break
		}
		item, isNewer, err := s.currentItem(opendivdb.DocumentName(wanted), request.Marks)
		if isNewer || err != nil {
			return fetchAnswer{NeedsMarks: isNewer}, err
		}
		answer.Items = append(answer.Items, item)
		size += len(item.Data)
	}
	answer.Answered = len(answer.Items)
	var err error
	answer.Position, err = s.finish(answer.Answered > 0)
	return answer, err
}

// finish is called after everything for an answer was read. If the answer has items, it raises the counter of the database, so
// that a folder that is restored to an earlier state can be recognised.
func (s *session) finish(hasItems bool) (opendivdb.Position, error) {
	if !hasItems {
		return opendivdb.Position{}, s.source.Check()
	}
	return s.advance()
}
