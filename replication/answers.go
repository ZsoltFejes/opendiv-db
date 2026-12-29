package replication

import (
	"context"
	"errors"
	"fmt"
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
}

// waitForBackup is the part of WaitForBackup that belongs to one run of the server.
func (s *session) waitForBackup(ctx context.Context) error {
	err := s.collected.Drained(ctx)
	if errors.Is(err, opendivdb.ErrSubscriptionClosed) {
		return errServerEnded
	}
	if err != nil {
		return fmt.Errorf("the server has not looked at the latest changes yet: %w", err)
	}
	number, release := s.changeLog.hold()
	defer release()
	return s.arrivals.wait(ctx, s.ended, number)
}

func (s *session) handler() http.Handler {
	handler := http.NewServeMux()
	handler.Handle("POST "+connectPath, answerWith(s, s.connect))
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
	// Check comes first, because it also takes over what another program with the same folder did in the meantime.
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

func (s *session) changes(ctx context.Context, request changesRequest) (changesAnswer, error) {
	if request.Session != s.id {
		return changesAnswer{}, errUnknownSession
	}
	changed := s.changeLog.changed()
	changes, more, known := s.changeLog.after(request.After, s.limits.answerDocuments)
	backup := askingBackupOf(ctx)
	s.arrivals.ask(backup, request, known)
	if known && len(changes) == 0 && request.Wait {
		waited := time.NewTimer(longestWait)
		defer waited.Stop()
		select {
		case <-changed:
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
		for _, item := range s.changedItems(change.Change) {
			answer.Items = append(answer.Items, item)
			size += len(item.Data)
		}
		answer.Last = change.number
	}
	var err error
	answer.Position, err = s.finish(len(answer.Items) > 0)
	return answer, err
}

// changedItems returns what is in the file of a changed document. The name comes from the library, so it is spelled right. But
// on some disks, a document with a similar name can have replaced this one since.
func (s *session) changedItems(change opendivdb.Change) []item {
	name := change.DocumentName
	document, err := s.database.Collection(name.Collection).Stored(name.ID)
	document.Collection = name.Collection
	switch {
	case errors.Is(err, opendivdb.ErrNotFound) && !change.Deleted:
		return []item{unreadableItem(name.Collection, name.ID, "the file is gone, but nobody deleted the document through the library")}
	case errors.Is(err, opendivdb.ErrNotFound):
		return []item{deletedItem(name.Collection, name.ID)}
	case err != nil:
		return []item{unreadableItem(name.Collection, name.ID, err.Error())}
	case document.ID != name.ID:
		return []item{deletedItem(name.Collection, name.ID), documentItem(document)}
	}
	return []item{documentItem(document)}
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
	answer := listAnswer{After: request.After, Through: request.After, End: true}
	collection := s.database.Collection(request.Collection)
	// Some disks also find the folder under a similar name, but there is no such collection.
	if err := collection.Check(); err != nil {
		if !hasNoFolder(err) {
			answer.Problem = err.Error()
		}
		return answer, s.source.Check()
	}
	var started time.Time
	for document, err := range collection.AllAfter(request.After) {
		if err != nil && document.FileName == "" {
			answer.Problem = err.Error()
			break
		}
		// The time starts with the first document, because finding the files of a large collection can take longer.
		if len(answer.Entries) == 0 {
			started = time.Now()
		}
		full := len(answer.Entries) == s.limits.listNames || len(answer.Entries) > 0 && time.Since(started) > s.limits.listTime
		if full || ctx.Err() != nil {
			answer.End = false
			break
		}
		entry := listEntry{FileName: document.FileName}
		switch {
		case err != nil:
			entry.Problem = err.Error()
		case document.FileName != document.ID && hasOtherFile(collection, document.Document):
			entry.Problem = fmt.Sprintf("the file has an old version of the document %q, which is in another file", document.ID)
		default:
			entry.ID, entry.Fingerprint = document.ID, fingerprint(document.Document)
		}
		answer.Entries = append(answer.Entries, entry)
		answer.Through = document.FileName
	}
	answer.Count = len(answer.Entries)
	return answer, s.source.Check()
}

// hasNoFolder reports whether an error of Collection.Check means that there is no collection with exactly this name.
func hasNoFolder(err error) bool {
	return errors.Is(err, opendivdb.ErrNotFound) || errors.Is(err, opendivdb.ErrInvalidName)
}

// hasOtherFile reports whether the file called like the document has something else. After a database was copied to a disk that
// tells letter case apart, writing apple no longer replaces the file Apple, although the document in that is apple.
func hasOtherFile(collection *opendivdb.Collection, document opendivdb.Document) bool {
	current, err := collection.Stored(document.ID)
	if errors.Is(err, opendivdb.ErrNotFound) {
		return false
	}
	return err != nil || fingerprint(current) != fingerprint(document)
}

func (s *session) fetch(_ context.Context, request fetchRequest) (fetchAnswer, error) {
	if request.Session != s.id {
		return fetchAnswer{}, errUnknownSession
	}
	var answer fetchAnswer
	size := 0
	for _, wanted := range request.Wanted {
		if len(answer.Items) == s.limits.answerDocuments || size >= s.limits.answerBytes {
			break
		}
		item := s.wantedItem(wanted)
		answer.Items = append(answer.Items, item)
		size += len(item.Data)
	}
	s.checkCollections(answer.Items)
	answer.Answered = len(answer.Items)
	var err error
	answer.Position, err = s.finish(answer.Answered > 0)
	return answer, err
}

// checkCollections corrects items after they were read. A document of a collection that cannot be read is not deleted. And some
// disks also find the folder under similar names, but there is no such collection.
func (s *session) checkCollections(items []item) {
	checked := make(map[string]error)
	for index, item := range items {
		problem, known := checked[item.Collection]
		if !known {
			problem = s.database.Collection(item.Collection).Check()
			checked[item.Collection] = problem
		}
		switch {
		case hasNoFolder(problem):
			items[index] = deletedItem(item.Collection, item.ID)
		case problem != nil && item.State == deleted:
			items[index] = unreadableItem(item.Collection, item.ID, problem.Error())
		}
	}
}

// wantedItem says that a document is deleted unless there is one with exactly this ID. Some disks also find the file under
// similar names.
func (s *session) wantedItem(wanted wantedDocument) item {
	document, err := s.database.Collection(wanted.Collection).Stored(wanted.FileName)
	switch {
	case errors.Is(err, opendivdb.ErrNotFound) || err == nil && document.ID != wanted.ID:
		return deletedItem(wanted.Collection, wanted.ID)
	case err != nil:
		return unreadableItem(wanted.Collection, wanted.ID, err.Error())
	}
	document.Collection = wanted.Collection
	return documentItem(document)
}

// finish is called after everything for an answer was read. If the answer has items, it raises the counter of the database, so
// that a folder that is restored to an earlier state can be recognised.
func (s *session) finish(hasItems bool) (opendivdb.Position, error) {
	if !hasItems {
		return opendivdb.Position{}, s.source.Check()
	}
	return s.advance()
}
