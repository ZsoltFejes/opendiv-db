package protocol_test

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

var allErrors = []error{
	opendivdb.ErrNotFound, opendivdb.ErrChanged, opendivdb.ErrInvalidName, opendivdb.ErrUnreadable, opendivdb.ErrWrongKey,
	opendivdb.ErrInvalidFilter, opendivdb.ErrReplica, opendivdb.ErrNotReplica, opendivdb.ErrReadOnly, opendivdb.ErrUnavailable,
	opendivdb.ErrIdentity, opendivdb.ErrSubscriptionClosed, opendivdb.ErrInUse, opendivdb.ErrClosed,
	protocol.ErrTooLarge, protocol.ErrTooManySubscriptions, protocol.ErrWrongPassword, protocol.ErrInvalidMessage,
	protocol.ErrIncompleteMessage, opendivdb.ErrCollectionDeleted,
}

// transfer returns what the client gets for an error of the server.
func transfer(t *testing.T, err error) (status int, received error) {
	t.Helper()
	status, problem := protocol.ProblemOf(err)
	var failure protocol.Failure
	sendAndReceive(t, protocol.Failure{Problem: problem}, &failure)
	return status, failure.Problem.Err()
}

func TestProblemKeepsError(t *testing.T) {
	for want, wantStatus := range map[error]int{
		opendivdb.ErrNotFound:            http.StatusNotFound,
		opendivdb.ErrChanged:             http.StatusPreconditionFailed,
		opendivdb.ErrInvalidName:         http.StatusBadRequest,
		opendivdb.ErrUnreadable:          http.StatusInternalServerError,
		opendivdb.ErrInvalidFilter:       http.StatusBadRequest,
		opendivdb.ErrReadOnly:            http.StatusForbidden,
		opendivdb.ErrUnavailable:         http.StatusServiceUnavailable,
		opendivdb.ErrCollectionDeleted:   http.StatusGone,
		protocol.ErrTooLarge:             http.StatusRequestEntityTooLarge,
		protocol.ErrTooManySubscriptions: http.StatusTooManyRequests,
		protocol.ErrWrongPassword:        http.StatusUnauthorized,
		protocol.ErrInvalidMessage:       http.StatusBadRequest,
		protocol.ErrIncompleteMessage:    http.StatusRequestTimeout,
	} {
		sent := fmt.Errorf("doing something: %w: Messages/<a>", want)
		status, received := transfer(t, sent)
		if status != wantStatus {
			t.Errorf("%v: status %d, want %d", want, status, wantStatus)
		}
		if received.Error() != sent.Error() {
			t.Errorf("%v: the text is %q, want %q", want, received, sent)
		}
		for _, other := range allErrors {
			if errors.Is(received, other) != (other == want) {
				t.Errorf("%v: errors.Is with %v returned %v", want, other, other != want)
			}
		}
		if statusAgain, receivedAgain := transfer(t, received); statusAgain != status || !errors.Is(receivedAgain, want) {
			t.Errorf("%v: sending it on gave %d and %v", want, statusAgain, receivedAgain)
		}
	}
}

// For the client, ErrClosed would mean that it was closed itself.
func TestClosedDatabaseIsUnavailable(t *testing.T) {
	status, received := transfer(t, fmt.Errorf("reading: %w", opendivdb.ErrClosed))
	if status != http.StatusServiceUnavailable || !errors.Is(received, opendivdb.ErrUnavailable) || errors.Is(received, opendivdb.ErrClosed) {
		t.Errorf("the client gets %v with status %d, want ErrUnavailable", received, status)
	}
}

func TestProblemKeepsUnknownErrorUnknown(t *testing.T) {
	for _, sent := range []error{errors.New("disk is full"), fmt.Errorf("closing: %w", opendivdb.ErrSubscriptionClosed)} {
		status, received := transfer(t, sent)
		if status != http.StatusInternalServerError || received == nil || received.Error() != sent.Error() {
			t.Errorf("%v became %v with status %d", sent, received, status)
		}
		for _, known := range allErrors {
			if errors.Is(received, known) {
				t.Errorf("%v became %v", sent, known)
			}
		}
	}
	if err := (protocol.Problem{Code: "from_a_later_version"}).Err(); err == nil || err.Error() != "from_a_later_version" {
		t.Errorf("a problem without a text became %v", err)
	}
}

func TestProblemHasValidText(t *testing.T) {
	_, received := transfer(t, fmt.Errorf("%w: a\xffb", opendivdb.ErrNotFound))
	if want := "document not found: a\ufffdb"; received.Error() != want || !errors.Is(received, opendivdb.ErrNotFound) {
		t.Errorf("got %q, want %q", received, want)
	}
}
