package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"log/slog"
	"net/http"
	"sync"
	"time"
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

// summaryTime is the time between two lines that a summary writes.
const summaryTime = time.Minute

// summary writes one line for all events of the same kind within a minute, because strangers decide how many there are.
type summary struct {
	log     *slog.Logger
	message string
	// waiting has a value if there may be events that no line has yet.
	waiting chan struct{}

	mutex         sync.Mutex
	count         int
	latestAddress string
}

func newSummary(log *slog.Logger, message string) *summary {
	return &summary{log: log, message: message, waiting: make(chan struct{}, 1)}
}

// add counts an event that was caused from an address.
func (s *summary) add(address string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.count++
	s.latestAddress = address
	select {
	case s.waiting <- struct{}{}:
	default:
	}
}

// writeUntil writes a line one minute after the first event, and so on, until ended is closed. Then it writes the rest at once.
func (s *summary) writeUntil(ended <-chan struct{}) {
	defer s.write()
	for {
		select {
		case <-s.waiting:
		case <-ended:
			return
		}
		select {
		case <-time.After(summaryTime):
			s.write()
		case <-ended:
			return
		}
	}
}

func (s *summary) write() {
	// The log is written without the lock, so that requests never wait for it.
	if count, latestAddress := s.take(); count > 0 {
		s.log.Warn(s.message, "count", count, "latest_address", latestAddress)
	}
}

// take returns what no line has yet, and starts to count again.
func (s *summary) take() (count int, latestAddress string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	count, s.count = s.count, 0
	select {
	case <-s.waiting:
	default:
	}
	return count, s.latestAddress
}
