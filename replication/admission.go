package replication

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"
)

// admission decides which connections stay open during one run of a Server. Everybody who reaches the port can connect, and
// each connection is an open file, of which the main program must not run out.
//
// Whoever has not proven yet that it has the key is a stranger. If there are too many, the one that came first has to leave: a
// backup proves in a moment that it has the key, so strangers cannot keep it out by staying.
type admission struct {
	// ctx ends when the server stops. What is closed after that was not refused.
	ctx                      context.Context
	maxStrangers, maxBackups int
	refusals                 *refusals

	mutex sync.Mutex
	// strangers are in the order in which they came.
	strangers []stranger
	backups   map[net.Conn]struct{}
}

type stranger struct {
	connection net.Conn
	since      time.Time
}

// follow is called by net/http when the state of a connection changes.
func (a *admission) follow(connection net.Conn, state http.ConnState) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	switch state {
	case http.StateNew:
		a.strangers = append(a.strangers, stranger{connection: connection, since: time.Now()})
		if len(a.strangers) > a.maxStrangers {
			a.refuse(a.strangers[0].connection)
			a.strangers = slices.Delete(a.strangers, 0, 1)
		}
	case http.StateActive: // The first request has arrived, which needs the key.
		if _, isStranger := a.removeStranger(connection); !isStranger {
			return
		}
		a.backups[connection] = struct{}{}
		if len(a.backups) > a.maxBackups {
			a.refuse(connection)
		}
	case http.StateClosed:
		delete(a.backups, connection)
		left, isStranger := a.removeStranger(connection)
		// Somebody who only connects can be a check whether the server is there.
		if isStranger && (watchedBelow(connection).received.Load() || time.Since(left.since) >= longestGreeting) {
			a.report(connection)
		}
	}
}

// removeStranger needs the mutex. It returns false if the connection is not one of the strangers any more.
func (a *admission) removeStranger(connection net.Conn) (stranger, bool) {
	index := slices.IndexFunc(a.strangers, func(other stranger) bool { return other.connection == connection })
	if index < 0 {
		return stranger{}, false
	}
	found := a.strangers[index]
	a.strangers = slices.Delete(a.strangers, index, index+1)
	return found, true
}

// refuse needs the mutex. It closes the connection below the encryption, because saying goodbye can take seconds if the other
// side does not listen.
func (a *admission) refuse(connection net.Conn) {
	a.report(connection)
	watchedBelow(connection).Close()
}

func (a *admission) report(connection net.Conn) {
	if a.ctx.Err() == nil {
		a.refusals.add(connection.RemoteAddr().String())
	}
}

// watchedBelow returns the connection that carries an encrypted one.
func watchedBelow(encrypted net.Conn) *watchedConnection {
	return encrypted.(*tls.Conn).NetConn().(*watchedConnection)
}

// refusals counts the connections that a Server refused in all its runs. It is safe for concurrent use.
type refusals struct {
	mutex         sync.Mutex
	count         int64
	latestAddress string
}

func (r *refusals) add(address string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.count++
	r.latestAddress = address
}

func (r *refusals) all() (count int64, latestAddress string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.count, r.latestAddress
}
