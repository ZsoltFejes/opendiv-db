package client

import (
	"errors"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

var (
	// ErrWrongPassword reports that the server does not accept the password.
	ErrWrongPassword = protocol.ErrWrongPassword
	// ErrTooLarge reports a value that is larger than the server allows.
	ErrTooLarge = protocol.ErrTooLarge
	// ErrTooManySubscriptions reports that the server has as many subscriptions as it allows.
	ErrTooManySubscriptions = protocol.ErrTooManySubscriptions
	// ErrClosed reports that Database.Close was called. Subscription.Next returns it together with
	// opendivdb.ErrSubscriptionClosed.
	ErrClosed = errors.New("connection to the database is closed")
)
