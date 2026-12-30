package replication

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// longestProblem is how much of the text of a problem is read.
const longestProblem = 4 << 10

// These are the most bytes of an answer. They are far more than a correct main copy sends, and keep a wrong one from taking all the memory.
const (
	longestConnectAnswer = 64 << 10
	// An answer with names has all collections, and one with a list has 10,000 documents, whose IDs and problems can be long.
	longestNames = 64 << 20
	longestList  = 128 << 20
	// The largest document has 1 GiB, and others can be in front of it.
	longestItems = 1<<30 + 128<<20
)

// client sends the requests of a backup, one after the other.
type client struct {
	address string
	http    *http.Client
	// session is the ID of the session that connect started.
	session string
	// marks is the revision of the marks that the backup has stored in this session, or 0 if it needs all of them.
	marks uint64
	// noteContact is called for each complete answer in a session, before anybody uses it. After an error, nobody does. The answer to
	// connect does not count, because it can be from another database, and the next one follows at once.
	noteContact func() error
}

type dialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// newClient returns a client whose connections are closed when ctx ends.
func newClient(ctx context.Context, address string, config *tls.Config, dial dialFunc) *client {
	transport := &http.Transport{
		TLSClientConfig: config,
		DialContext: func(dialing context.Context, network, address string) (net.Conn, error) {
			connection, err := dial(dialing, network, address)
			if err != nil {
				return nil, err
			}
			return watch(ctx, connection, longestSilence), nil
		},
	}
	// The main copy never redirects. Following would send the request to somebody else, and maybe without encryption.
	stay := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client{
		address: address, http: &http.Client{Transport: transport, CheckRedirect: stay},
		noteContact: func() error { return nil },
	}
}

func (c *client) connect(ctx context.Context, position opendivdb.Position) (connectAnswer, error) {
	answer, err := ask[connectAnswer](ctx, c, connectPath, connectRequest{Position: position}, longestConnectAnswer)
	if err == nil && answer.Session != c.session {
		c.session, c.marks = answer.Session, 0
	}
	return answer, err
}

// errWrongAnswer reports an answer that does not fit its request, so nothing in it can be used.
var errWrongAnswer = errors.New("the main copy sent an answer that does not fit the question")

// errNewMarks reports that the main copy has newer marks than those that the backup has stored. The same request can succeed when it has them.
var errNewMarks = errors.New("collections of the main copy were deleted, restored or removed")

// askMarks does not change what the client says about the marks, because the backup has not stored them yet.
func (c *client) askMarks(ctx context.Context, isNew bool) (marksAnswer, error) {
	answer, err := askInSession[marksAnswer](ctx, c, marksPath, marksRequest{Session: c.session, IsNew: isNew}, longestNames)
	if err == nil && answer.Revision == 0 {
		return marksAnswer{}, errWrongAnswer
	}
	return answer, err
}

func (c *client) changes(ctx context.Context, after uint64, wait bool) (changesAnswer, error) {
	request := changesRequest{Session: c.session, Marks: c.marks, After: after, Wait: wait}
	return askInSession[changesAnswer](ctx, c, changesPath, request, longestItems)
}

func (c *client) collections(ctx context.Context) (collectionsAnswer, error) {
	request := collectionsRequest{Session: c.session, Marks: c.marks}
	answer, err := askInSession[collectionsAnswer](ctx, c, collectionsPath, request, longestNames)
	if err == nil && answer.NeedsMarks {
		return collectionsAnswer{}, errNewMarks
	}
	return answer, err
}

// list asks for the documents behind a place. The answer has a problem, or the end of the list, or gets closer to it.
func (c *client) list(ctx context.Context, collection string, after opendivdb.Place) (listAnswer, error) {
	request := listRequest{Session: c.session, Marks: c.marks, Collection: collection, After: after}
	answer, err := askInSession[listAnswer](ctx, c, listPath, request, longestList)
	if err == nil && answer.NeedsMarks {
		err = errNewMarks
	}
	if err != nil {
		return listAnswer{}, err
	}
	// Otherwise, the next request would be the same again, or an earlier one.
	hasProgress := cmp.Or(cmp.Compare(answer.Through.Hash, after.Hash), cmp.Compare(answer.Through.ID, after.ID)) > 0
	isUseful := answer.Problem != "" || answer.IsGone || answer.End || hasProgress
	if answer.After != after || answer.Count != len(answer.Entries)+len(answer.Damage) || !isUseful {
		return listAnswer{}, errWrongAnswer
	}
	return answer, nil
}

// fetch asks for documents. The answer has an item for the first ones, in the same order, and for at least one of them.
func (c *client) fetch(ctx context.Context, wanted []wantedDocument) (fetchAnswer, error) {
	answer, err := askInSession[fetchAnswer](ctx, c, fetchPath, fetchRequest{Session: c.session, Marks: c.marks, Wanted: wanted}, longestItems)
	if err == nil && answer.NeedsMarks {
		err = errNewMarks
	}
	if err != nil {
		return fetchAnswer{}, err
	}
	isWrong := answer.Answered != len(answer.Items) || len(answer.Items) == 0 || len(answer.Items) > len(wanted)
	for index := 0; index < len(answer.Items) && !isWrong; index++ {
		isWrong = answer.Items[index].Collection != wanted[index].Collection || answer.Items[index].ID != wanted[index].ID
	}
	if isWrong {
		return fetchAnswer{}, errWrongAnswer
	}
	return answer, nil
}

// errLongAnswer reports an answer that is longer than any correct one.
var errLongAnswer = errors.New("the answer of the main copy is too long")

// limitedReader returns errLongAnswer in the place of what is behind the limit, so that nobody takes the beginning for everything.
type limitedReader struct {
	io.Reader
	left int64
}

func (r *limitedReader) Read(buffer []byte) (int, error) {
	if r.left <= 0 {
		return 0, errLongAnswer
	}
	count, err := r.Reader.Read(buffer[:min(int64(len(buffer)), r.left)])
	r.left -= int64(count)
	return count, err
}

// askInSession is ask for all requests after connect.
func askInSession[Answer any](ctx context.Context, client *client, path string, request any, longest int64) (Answer, error) {
	answer, err := ask[Answer](ctx, client, path, request, longest)
	if err == nil {
		err = client.noteContact()
	}
	return answer, err
}

// ask sends a message and returns the answer, which can have less than longest bytes.
func ask[Answer any](ctx context.Context, client *client, path string, message any, longest int64) (Answer, error) {
	var answer Answer
	var body bytes.Buffer
	if err := writeMessage(&body, message); err != nil {
		return answer, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+client.address+path, &body)
	if err != nil {
		return answer, fmt.Errorf("asking the main copy: %w", err)
	}
	response, err := client.http.Do(request)
	if err != nil {
		return answer, fmt.Errorf("asking the main copy: %w", err)
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		limited := &limitedReader{Reader: response.Body, left: longest}
		if err := readMessage(limited, &answer); err != nil {
			return answer, err
		}
		// The connection can be used again only after the end was read. This also notices an end that is missing.
		if _, err := io.Copy(io.Discard, limited); err != nil {
			return answer, fmt.Errorf("receiving message: %w", err)
		}
		return answer, nil
	case http.StatusConflict:
		return answer, errUnknownSession
	case http.StatusNotFound:
		return answer, ErrIncompatible
	}
	problem, err := io.ReadAll(io.LimitReader(response.Body, longestProblem))
	if err != nil {
		return answer, fmt.Errorf("asking the main copy: %w", err)
	}
	return answer, errors.New("the main copy reports: " + cmp.Or(strings.TrimSpace(string(problem)), response.Status))
}
