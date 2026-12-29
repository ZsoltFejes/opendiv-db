package client

import (
	"bufio"
	"context"
	"io"
	"net/http"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
)

// stream is the answer to a subscription, which goes on until one side ends it.
type stream struct {
	body     io.Closer
	messages *bufio.Reader
	end      func()
}

// openStream sends a request for a subscription and returns when the server has accepted it. ctx ends the stream, and starting
// only the attempt to open it.
func (d *Database) openStream(starting, ctx context.Context, request request) (*stream, error) {
	if err := d.ended(starting); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	running, release := d.forRequest(ctx)
	end := func() {
		cancel()
		release()
	}
	started := context.AfterFunc(starting, cancel)
	defer started()
	response, err := d.send(running, request)
	if err != nil {
		end()
		return nil, d.interrupted(starting, err)
	}
	opened := &stream{body: response.Body, messages: bufio.NewReader(endless{response.Body}), end: end}
	err = d.refusal(starting, response)
	if err == nil && !started() {
		err = d.interrupted(starting, starting.Err())
	}
	if err != nil {
		opened.close()
		return nil, err
	}
	return opened, nil
}

// refusal returns nil if the server has accepted a subscription, and a refusedError otherwise.
func (d *Database) refusal(ctx context.Context, response *http.Response) error {
	switch {
	case response.StatusCode != http.StatusOK:
		return refusedError{d.failure(ctx, response)}
	case response.Header.Get("Content-Type") != protocol.SubscriptionType:
		return refusedError{d.unreadable(ctx, response, nil)}
	}
	return nil
}

// refusedError is the reason why there is no subscription although an answer has arrived.
type refusedError struct {
	reason error
}

func (e refusedError) Error() string { return e.reason.Error() }
func (e refusedError) Unwrap() error { return e.reason }

// next waits for the next message. The error is protocol.ErrInvalidMessage if there is one that cannot be read. After any other
// error, nothing more will come.
func (s *stream) next() (protocol.Message, error) {
	var message protocol.Message
	if err := protocol.Decode(s.messages, &message); err != nil {
		return protocol.Message{}, err
	}
	return message, nil
}

func (s *stream) close() {
	s.end()
	s.body.Close()
}

// endless reads an answer that has no end. If it ends, it was broken off, which can be in the middle of a message.
type endless struct {
	content io.Reader
}

func (e endless) Read(buffer []byte) (int, error) {
	count, err := e.content.Read(buffer)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return count, err
}
