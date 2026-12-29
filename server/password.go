package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
)

// password is the SHA-256 of the password. Hashes have the same length, so comparing them does not show how long the password
// is.
type password [sha256.Size]byte

// isIn reports whether a request has the password, and no user name. There are no users, and a name that is ignored today
// would stop to work, or mean something else, as soon as there are.
func (p password) isIn(request *http.Request) bool {
	user, given, _ := request.BasicAuth()
	hash := sha256.Sum256([]byte(given))
	return subtle.ConstantTimeCompare(hash[:], p[:]) == 1 && user == ""
}
