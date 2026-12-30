package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// longestProblem is how much is read of an answer that says why a request failed. Whatever is longer is not from our server.
const longestProblem = 64 << 10

// request is a question to the server.
type request struct {
	method, path string
	// names are the parameters in the URL, or nil.
	names url.Values
	// condition is the header that says when a document may be saved, or empty.
	condition, conditionValue string
	body                      []byte
}

// ask sends a request and reads the answer into answer, which must be a pointer to an empty message, or nil if the server only
// confirms the request.
func (d *Database) ask(ctx context.Context, request request, answer any) error {
	if err := d.ended(ctx); err != nil {
		return err
	}
	running, release := d.forRequest(ctx)
	defer release()
	response, err := d.send(running, request)
	if err != nil {
		return d.interrupted(ctx, err)
	}
	defer response.Body.Close()

	wanted := http.StatusOK
	if answer == nil {
		wanted = http.StatusNoContent
	}
	if response.StatusCode != wanted {
		return d.failure(ctx, response)
	}
	if answer == nil {
		return nil
	}
	if err := protocol.Decode(response.Body, answer); err != nil {
		return d.unreadable(ctx, response, err)
	}
	// Without reading to the end, HTTP/2 would tell the server to stop. The answer is complete, so an error does not matter.
	_, _ = io.Copy(io.Discard, response.Body)
	return nil
}

// ended returns the error for a request that must not be sent any more, or nil. The transport does not promise that it looks at
// the context before it sends anything.
func (d *Database) ended(ctx context.Context) error {
	if d.opened.Err() != nil || ctx.Err() != nil {
		return d.interrupted(ctx, ctx.Err())
	}
	return nil
}

// send returns the answer to a request as soon as it starts. running comes from forRequest, and must not end before the answer was
// read.
//
// It uses the transport directly, because an http.Client would follow redirects, and the password must not go anywhere else.
// The transport repeats a request by itself only if the server cannot have seen it: it was not sent at all, or HTTP/2 says that
// the server refused it or stopped before it.
func (d *Database) send(running context.Context, request request) (*http.Response, error) {
	message, err := http.NewRequestWithContext(running, request.method, "https://"+d.address+request.path, bytes.NewReader(request.body))
	if err != nil {
		return nil, err
	}
	message.URL.RawQuery = request.names.Encode()
	if request.condition != "" {
		message.Header.Set(request.condition, request.conditionValue)
	}
	d.authorize(message)
	response, err := d.transport.RoundTrip(message)
	if cause := context.Cause(running); err != nil && errors.Is(cause, errUnreachable) {
		return nil, cause
	}
	return response, err
}

// failure returns the error that the server reports.
func (d *Database) failure(ctx context.Context, response *http.Response) error {
	var failure protocol.Failure
	err := protocol.Decode(io.LimitReader(response.Body, longestProblem), &failure)
	switch {
	case err == nil && failure.Problem.Code != "":
		return failure.Problem.Err()
	case response.StatusCode == http.StatusRequestHeaderFieldsTooLarge && response.Request.URL.RawQuery != "":
		// Only the names can make the header of a request long. The answer comes from net/http or from a server in between.
		return fmt.Errorf("%w: it is too long for the server", opendivdb.ErrInvalidName)
	}
	return d.unreadable(ctx, response, err)
}

// errForeignAnswer reports that something else is at the address, or between the server and the client.
var errForeignAnswer = errors.New("this is not an answer of an opendiv-db server")

// unreadable returns the error for an answer that could not be decoded because of err, which is nil if only something is
// missing in it.
func (d *Database) unreadable(ctx context.Context, response *http.Response, err error) error {
	if err != nil && err != io.EOF && !errors.Is(err, protocol.ErrInvalidMessage) {
		return d.interrupted(ctx, err)
	}
	if err == nil || err == io.EOF {
		return fmt.Errorf("%w: %s", errForeignAnswer, response.Status)
	}
	return fmt.Errorf("%w: %s: %w", errForeignAnswer, response.Status, err)
}

// interrupted returns the error for a request that ended without an answer because of err. If the context has ended, the error
// always says so, also if the connection broke at the same moment. If it has not, the error never says so, although a failed
// attempt to connect can be a context.DeadlineExceeded.
func (d *Database) interrupted(ctx context.Context, err error) error {
	switch ended := ctx.Err(); {
	case d.opened.Err() != nil:
		return ErrClosed
	case ended != nil && !errors.Is(err, ended):
		return fmt.Errorf("%w: %w", ended, err)
	case ended == nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		return errors.New(err.Error())
	}
	return err
}
