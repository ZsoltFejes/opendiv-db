package server

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// summaryTime is the time between two lines of the same kind that a summary writes.
const summaryTime = time.Minute

// kind is what events have in common that get one line together. There must be only a limited number of them.
type kind struct {
	level   slog.Level
	message string
	// code and cause are empty except for errors of the server.
	code, cause string
}

var (
	wrongPassword     = kind{level: slog.LevelWarn, message: "refused requests without the right password"}
	slowStranger      = kind{level: slog.LevelWarn, message: "closed connections that did not send the password in time"}
	earlyStranger     = kind{level: slog.LevelWarn, message: "connections ended before they sent the password"}
	refusedConnection = kind{level: slog.LevelWarn, message: "closed connections because there were too many"}
)

// events are those of one kind that no line has yet.
type events struct {
	count         int
	latestAddress string
}

// summary writes one line for all events of the same kind within a minute, because others decide how many there are.
type summary struct {
	log *slog.Logger
	// waiting has a value if there may be events that no line has yet.
	waiting chan struct{}

	mutex  sync.Mutex
	events map[kind]events
}

func newSummary(log *slog.Logger) *summary {
	return &summary{log: log, waiting: make(chan struct{}, 1), events: map[kind]events{}}
}

// add counts an event that was caused from an address.
func (s *summary) add(kind kind, address string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.events[kind] = events{count: s.events[kind].count + 1, latestAddress: address}
	select {
	case s.waiting <- struct{}{}:
	default:
	}
}

// writeUntil writes one minute after the first event, and so on, until ended is closed. Then it writes the rest at once.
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
	for kind, events := range s.take() {
		attributes := []any{"count", events.count, "latest_address", events.latestAddress}
		if kind.code != "" {
			attributes = append(attributes, "code", kind.code)
		}
		if kind.cause != "" {
			attributes = append(attributes, "cause", kind.cause)
		}
		s.log.Log(context.Background(), kind.level, kind.message, attributes...)
	}
}

// take returns what no line has yet, and starts to count again.
func (s *summary) take() map[kind]events {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	taken := s.events
	s.events = map[kind]events{}
	select {
	case <-s.waiting:
	default:
	}
	return taken
}
