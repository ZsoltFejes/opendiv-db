package client

import (
	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

var (
	// ErrWrongPassword reports that the server does not accept the password.
	ErrWrongPassword = protocol.ErrWrongPassword
	// ErrTooLarge reports a value that is larger than the server allows.
	ErrTooLarge = protocol.ErrTooLarge
	// ErrTooManySubscriptions reports that the server has as many subscriptions as it allows.
	ErrTooManySubscriptions = protocol.ErrTooManySubscriptions
	// ErrClosed reports that Database.Close was called. It is an opendivdb.ErrClosed. Subscription.Next returns it together with
	// opendivdb.ErrSubscriptionClosed. If the server closes its database, that is opendivdb.ErrUnavailable.
	ErrClosed error = closedError{}
)

type closedError struct{}

func (closedError) Error() string { return "connection to the database is closed" }

// Is reports whether target is the error with which the package opendivdb reports the same.
func (closedError) Is(target error) bool { return target == opendivdb.ErrClosed }
