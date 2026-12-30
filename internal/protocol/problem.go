package protocol

import (
	"cmp"
	"errors"
	"net/http"
	"strings"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

var (
	// ErrTooLarge reports a document that is larger than the server allows.
	ErrTooLarge = errors.New("document is too large")
	// ErrTooManySubscriptions reports that the server has as many subscriptions as it allows.
	ErrTooManySubscriptions = errors.New("too many subscriptions")
	// ErrWrongPassword reports that the password of a request is missing or wrong.
	ErrWrongPassword = errors.New("wrong password")
	// ErrInvalidMessage reports a message that cannot be read, or that does not fit to the ones before.
	ErrInvalidMessage = errors.New("invalid message")
	// ErrIncompleteMessage reports a request that did not arrive completely, because the connection was cut or stood still. The
	// same request can work the next time, unlike one with ErrInvalidMessage.
	ErrIncompleteMessage = errors.New("message did not arrive completely")
)

// unknownCode stands for every error that is not in knownErrors.
const unknownCode = "unknown"

// knownErrors has the errors that a client can get. The other errors of the package come from opening, copying or
// identifying a database, or from a subscription that was ended on the same side. An error can be several of them, and the first one counts.
var knownErrors = []struct {
	err    error
	code   string
	status int
}{
	{opendivdb.ErrCollectionDeleted, "collection_deleted", http.StatusGone},
	{opendivdb.ErrCollectionMissing, "collection_missing", http.StatusServiceUnavailable},
	{opendivdb.ErrNotFound, "not_found", http.StatusNotFound},
	{opendivdb.ErrChanged, "changed", http.StatusPreconditionFailed},
	{opendivdb.ErrInvalidName, "invalid_name", http.StatusBadRequest},
	{opendivdb.ErrUnreadable, "unreadable", http.StatusInternalServerError},
	{opendivdb.ErrInvalidFilter, "invalid_filter", http.StatusBadRequest},
	{opendivdb.ErrReadOnly, "read_only", http.StatusForbidden},
	{opendivdb.ErrUnavailable, "unavailable", http.StatusServiceUnavailable},
	{ErrTooLarge, "too_large", http.StatusRequestEntityTooLarge},
	{ErrTooManySubscriptions, "too_many_subscriptions", http.StatusTooManyRequests},
	{ErrWrongPassword, "wrong_password", http.StatusUnauthorized},
	{ErrInvalidMessage, "invalid_message", http.StatusBadRequest},
	{ErrIncompleteMessage, "incomplete_message", http.StatusRequestTimeout},
}

// Problem is an error on its way to the client.
type Problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Failure is the body of an answer to a request that failed.
type Failure struct {
	Problem Problem `json:"error"`
}

// ProblemOf returns what the client gets for err, which must not be nil, and the HTTP status that fits. The message is the
// text of err, in which bytes that are not valid UTF-8 are replaced. A client gets ErrUnavailable instead of ErrClosed, which would mean
// that it was closed itself.
func ProblemOf(err error) (status int, problem Problem) {
	message := strings.ToValidUTF8(err.Error(), "\ufffd")
	if errors.Is(err, opendivdb.ErrClosed) {
		err = opendivdb.ErrUnavailable
	}
	for _, known := range knownErrors {
		if errors.Is(err, known.err) {
			return known.status, Problem{Code: known.code, Message: message}
		}
	}
	return http.StatusInternalServerError, Problem{Code: unknownCode, Message: message}
}

// Err returns the error on the side of the client. It has the text of the original one, and errors.Is finds the same error
// of the package in it, if the original had one that a client can get.
func (p Problem) Err() error {
	received := &receivedError{text: cmp.Or(p.Message, p.Code)}
	for _, known := range knownErrors {
		if known.code == p.Code {
			received.cause = known.err
		}
	}
	if received.cause == opendivdb.ErrCollectionMissing {
		received.cause = errors.Join(received.cause, opendivdb.ErrUnavailable) // The package always returns both.
	}
	return received
}

// receivedError has the text apart from the cause, because the text already contains that of the cause.
type receivedError struct {
	text  string
	cause error // nil if it is unknown
}

func (e *receivedError) Error() string { return e.text }
func (e *receivedError) Unwrap() error { return e.cause }
