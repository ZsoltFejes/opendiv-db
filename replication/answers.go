package replication

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// errUnknownSession reports that the server was started again since the backup connected, so that its numbers mean nothing now.
var errUnknownSession = errors.New("the main copy was started again")

// session answers the requests of all backups during one run of a Server. Each answer is read first and then checked against
// the identity file, so that an empty folder in the place of the database is never taken for a database without documents.
type session struct {
	*Server
	id        string
	changeLog *changeLog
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

func (s *session) connect(_ context.Context, request connectRequest) (connectAnswer, error) {
	return connectAnswer{
		Source:  s.source.ID(),
		Reached: s.source.Reached(request.Position),
		Session: s.id,
		Last:    s.changeLog.latest(),
	}, s.source.Check()
}

func (s *session) changes(ctx context.Context, request changesRequest) (changesAnswer, error) {
	if request.Session != s.id {
		return changesAnswer{}, errUnknownSession
	}
	changed := s.changeLog.changed()
	names, more, known := s.changeLog.after(request.After, s.limits.answerDocuments)
	if known && len(names) == 0 && request.Wait {
		waited := time.NewTimer(longestWait)
		defer waited.Stop()
		select {
		case <-changed:
		case <-waited.C:
		case <-ctx.Done():
			return changesAnswer{}, ctx.Err()
		}
		names, more, known = s.changeLog.after(request.After, s.limits.answerDocuments)
	}
	answer := changesAnswer{Known: known, Last: request.After, More: more}
	if !known {
		answer.Last = s.changeLog.latest()
	}
	size := 0
	for _, change := range names {
		if size >= s.limits.answerBytes {
			answer.More = true
			break
		}
		for _, item := range s.changedItems(change.name) {
			answer.Items = append(answer.Items, item)
			size += len(item.Data)
		}
		answer.Last = change.number
	}
	if err := s.keepLost(answer.Items); err != nil {
		return changesAnswer{}, err
	}
	var err error
	answer.Position, err = s.finish(len(answer.Items) > 0)
	return answer, err
}

// keepLost changes deleted items to unreadable ones if the folder of their collection is gone or not available, so that the
// backup keeps the documents. Deleting documents through the library never removes the folder.
func (s *session) keepLost(items []item) error {
	isDeleted := func(item item) bool { return item.State == deleted }
	if !slices.ContainsFunc(items, isDeleted) {
		return nil
	}
	problems, err := s.problems()
	if err != nil {
		return err
	}
	for index, item := range items {
		problem, found := problems[item.Collection]
		if !found {
			problem = "the folder of the collection is gone"
		}
		if isDeleted(item) && problem != "" {
			items[index] = unreadableItem(item.Collection, item.ID, problem)
		}
	}
	return nil
}

// changedItems returns what is in the file of a changed document. The name comes from the library, so it is spelled right. But
// on some disks, a document with a similar name can have replaced this one since.
func (s *session) changedItems(name opendivdb.DocumentName) []item {
	document, err := s.database.Collection(name.Collection).Stored(name.ID)
	document.Collection = name.Collection
	switch {
	case errors.Is(err, opendivdb.ErrNotFound):
		return []item{deletedItem(name.Collection, name.ID)}
	case err != nil:
		return []item{unreadableItem(name.Collection, name.ID, err.Error())}
	case document.ID != name.ID:
		return []item{deletedItem(name.Collection, name.ID), documentItem(document)}
	}
	return []item{documentItem(document)}
}

func (s *session) collections(_ context.Context, request collectionsRequest) (collectionsAnswer, error) {
	if request.Session != s.id {
		return collectionsAnswer{}, errUnknownSession
	}
	problems, err := s.problems()
	if err != nil {
		return collectionsAnswer{}, err
	}
	return collectionsAnswer{Names: slices.Sorted(maps.Keys(problems))}, s.source.Check()
}

// problems returns the exact names of all collections, and for each the reason why it cannot be read, or an empty text.
func (s *session) problems() (map[string]string, error) {
	collections, err := s.database.Collections()
	if err != nil {
		return nil, err
	}
	problems := make(map[string]string, len(collections))
	for _, collection := range collections {
		problems[collection.Name] = ""
		if collection.Err != nil {
			problems[collection.Name] = collection.Err.Error()
		}
	}
	return problems, nil
}

func (s *session) list(ctx context.Context, request listRequest) (listAnswer, error) {
	if request.Session != s.id {
		return listAnswer{}, errUnknownSession
	}
	problems, err := s.problems()
	if err != nil {
		return listAnswer{}, err
	}
	answer := listAnswer{After: request.After, Through: request.After, End: true}
	// Some disks also find the folder under a similar name, but there is no such collection.
	problem, found := problems[request.Collection]
	if !found || problem != "" {
		answer.Problem = problem
		return answer, s.source.Check()
	}
	var started time.Time
	for document, err := range s.database.Collection(request.Collection).AllAfter(request.After) {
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
		if err != nil {
			entry.Problem = err.Error()
		} else {
			entry.ID, entry.Fingerprint = document.ID, fingerprint(document.Document)
		}
		answer.Entries = append(answer.Entries, entry)
		answer.Through = document.FileName
	}
	answer.Count = len(answer.Entries)
	return answer, s.source.Check()
}

func (s *session) fetch(_ context.Context, request fetchRequest) (fetchAnswer, error) {
	if request.Session != s.id {
		return fetchAnswer{}, errUnknownSession
	}
	problems, err := s.problems()
	if err != nil {
		return fetchAnswer{}, err
	}
	var answer fetchAnswer
	size := 0
	for _, wanted := range request.Wanted {
		if len(answer.Items) == s.limits.answerDocuments || size >= s.limits.answerBytes {
			break
		}
		item := s.wantedItem(wanted, problems)
		answer.Items = append(answer.Items, item)
		size += len(item.Data)
	}
	answer.Answered = len(answer.Items)
	answer.Position, err = s.finish(answer.Answered > 0)
	return answer, err
}

// wantedItem says that a document is deleted unless there is one with exactly this collection and ID. Some disks also find the
// file under similar names.
func (s *session) wantedItem(wanted wantedDocument, problems map[string]string) item {
	problem, found := problems[wanted.Collection]
	switch {
	case !found:
		return deletedItem(wanted.Collection, wanted.ID)
	case problem != "":
		return unreadableItem(wanted.Collection, wanted.ID, problem)
	}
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
