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
	return &client{address: address, http: &http.Client{Transport: transport, CheckRedirect: stay}}
}

func (c *client) connect(ctx context.Context, position opendivdb.Position) (connectAnswer, error) {
	answer, err := ask[connectAnswer](ctx, c, connectPath, connectRequest{Position: position}, longestConnectAnswer)
	if err == nil {
		c.session = answer.Session
	}
	return answer, err
}

// errWrongAnswer reports an answer that does not fit its request, so nothing in it can be used.
var errWrongAnswer = errors.New("the main copy sent an answer that does not fit the question")

func (c *client) changes(ctx context.Context, after uint64, wait bool) (changesAnswer, error) {
	return ask[changesAnswer](ctx, c, changesPath, changesRequest{Session: c.session, After: after, Wait: wait}, longestItems)
}

func (c *client) collections(ctx context.Context) (collectionsAnswer, error) {
	return ask[collectionsAnswer](ctx, c, collectionsPath, collectionsRequest{Session: c.session}, longestNames)
}

// list asks for the documents behind a place. The answer has a problem, or the end of the list, or gets closer to it.
func (c *client) list(ctx context.Context, collection string, after opendivdb.Place) (listAnswer, error) {
	answer, err := ask[listAnswer](ctx, c, listPath, listRequest{Session: c.session, Collection: collection, After: after}, longestList)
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
	answer, err := ask[fetchAnswer](ctx, c, fetchPath, fetchRequest{Session: c.session, Wanted: wanted}, longestItems)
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
