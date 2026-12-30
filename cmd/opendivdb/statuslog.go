package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
)

const (
	// statusInterval is the time between two looks at the status. Every interruption lasts at least a second, so none is missed.
	statusInterval = 500 * time.Millisecond
	// longestBehind is how long the backup may not be up to date without a warning, and the time between two warnings.
	longestBehind = time.Hour
	// reportPause is for what can change with each look: a connection that comes and goes, and documents that could not be copied
	// while both copies are compared. After a report, the next one about the same waits so long.
	reportPause = time.Minute
	// mostListed is how many documents a report names, or collections and damaged parts of them. The one at the end names all that the status has.
	mostListed = 10
)

// unknownNumber is in the last line of a backup that cannot say how many documents could not be copied.
const unknownNumber = "unknown"

// statusLog writes what changes in the status of a backup. One goroutine at a time can use it.
type statusLog struct {
	log *slog.Logger
	// ending says that this is the last look, so nothing can wait.
	ending bool

	// connection is the present one, and loggedConnection what the log says.
	connection, loggedConnection connection
	connectionReported           time.Time
	// interruptions is how often the connection was lost since the last line about it.
	interruptions int

	// wasUpToDate says that the log has the line for the first time, and saysUpToDate that no later line says something else. The
	// backup can have fallen behind since. Only the last line of the main copy says that it has every change.
	wasUpToDate, saysUpToDate bool
	// Only a later time than notUpToDate shows that the backup is up to date again.
	notUpToDate time.Time
	// upToDate is when the backup was up to date the last time, or the time of the start.
	upToDate time.Time
	warned   time.Time

	loggedNotCopied   notCopiedReport
	notCopiedReported time.Time
	// hasCompared says that notCopied is about all documents. Before the first comparison, the backup does not know them.
	hasCompared bool
	notCopied   int
}

// connection is whether copying works, or the problem if there was one.
type connection struct {
	works   bool
	problem string
}

// notCopiedReport is what the status says about documents that could not be copied. It names only the first ones.
type notCopiedReport struct {
	count int
	named []namedDocument
}

type namedDocument struct {
	collection, id, reason string
	level                  slog.Level
}

func newStatusLog(log *slog.Logger, started time.Time) *statusLog {
	return &statusLog{log: log, upToDate: started}
}

// follow looks at the status again and again until ended is closed, and then once more. The package replication does not tell when
// the status changes.
func (l *statusLog) follow(status func() replication.Status, ended <-chan struct{}) {
	ticker := time.NewTicker(statusInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.add(status(), time.Now())
		case <-ended:
			l.ending = true
			l.add(status(), time.Now())
			return
		}
	}
}

// notCopiedAtEnd returns how many documents could not be copied, or unknownNumber. Both copies must have been compared for the number,
// which a backup cannot do if it is started again after the main copy has ended.
func (l *statusLog) notCopiedAtEnd() any {
	if !l.hasCompared {
		return unknownNumber
	}
	return l.notCopied
}

// add writes what is different in a status, which is the current one at the time now.
func (l *statusLog) add(status replication.Status, now time.Time) {
	l.addConnection(status, now)
	l.addNotCopied(status, now)
	l.addUpToDate(status, now)
}

// mustWait returns whether a report comes too early after the last one.
func (l *statusLog) mustWait(reported, now time.Time) bool {
	return !l.ending && !reported.IsZero() && now.Sub(reported) < reportPause
}

// addConnection writes an interruption and its end at once. Others that follow within the pause are only counted, and after it, one
// line says how the connection is then.
//
// It does not write anything when the connection is lost without a problem: the problem follows at once, unless the program stops.
func (l *statusLog) addConnection(status replication.Status, now time.Time) {
	switch {
	case status.Problem != nil:
		if l.connection.works {
			l.interruptions++
			l.notUpToDate = now
		}
		l.connection = connection{problem: textWithoutPaths(status.Problem)}
	case status.Connected:
		l.connection = connection{works: true}
	}
	if l.connection == l.loggedConnection && l.interruptions == 0 {
		return
	}
	isEnd := l.connection.works && l.interruptions == 0
	if !isEnd {
		if l.mustWait(l.connectionReported, now) {
			return
		}
		l.connectionReported = now
	}
	var attributes []any
	if !l.connection.works {
		attributes = append(attributes, "problem", l.connection.problem)
	}
	if l.interruptions > 1 || l.connection.works && l.interruptions > 0 {
		attributes = append(attributes, "interruptions", l.interruptions)
	}
	if l.connection.works {
		l.log.Info("connected to the main copy", attributes...)
	} else {
		l.log.Warn("nothing can be copied at the moment", attributes...)
	}
	l.loggedConnection, l.interruptions, l.saysUpToDate = l.connection, 0, false
}

// addNotCopied compares the documents and not only their number. The end of the log always names them, because the main copy refers
// to it, and because a change beyond the documents that the status names cannot be seen.
func (l *statusLog) addNotCopied(status replication.Status, now time.Time) {
	l.hasCompared, l.notCopied = !status.UpToDate.IsZero(), status.NotCopiedCount
	report := notCopiedReport{count: status.NotCopiedCount}
	for _, document := range status.NotCopied {
		report.named = append(report.named, namedDocument{
			collection: document.Collection, id: document.ID, reason: reasonFor(document), level: levelFor(document.Reason),
		})
	}
	isSame := report.count == l.loggedNotCopied.count && slices.Equal(report.named, l.loggedNotCopied.named)
	if isSame && (!l.ending || report.count == 0) || l.mustWait(l.notCopiedReported, now) {
		return
	}
	l.loggedNotCopied, l.notCopiedReported = report, now
	if report.count == 0 {
		l.log.Info("there are no documents any more that could not be copied", "count", 0)
		return
	}
	listed := report.named
	if !l.ending {
		listed = listed[:min(len(listed), mostListed)]
	}
	message := "some documents could not be copied"
	if report.count > len(listed) {
		message += ", more than are named here"
	}
	l.log.Warn(message, "count", report.count, "listed", len(listed))
	for _, document := range listed {
		attributes := []any{"collection", document.collection}
		if document.id != "" { // Otherwise it is the whole collection or a damaged part of it.
			attributes = append(attributes, "id", document.id)
		}
		l.log.Log(context.Background(), document.level, "not copied", append(attributes, "reason", document.reason)...)
	}
}

// levelFor returns the level of a line that names what cannot be used or copied because of err. A missing collection is an error, on whichever
// side it is missing, because all of its files are gone although nobody deleted it, so its documents can be lost.
func levelFor(err error) slog.Level {
	if errors.Is(err, opendivdb.ErrCollectionMissing) || errors.Is(err, replication.ErrCollectionMissing) {
		return slog.LevelError
	}
	return slog.LevelWarn
}

const (
	// inTheBackup is how the package replication begins the reasons that are about the backup and not about the main copy.
	inTheBackup = "in the backup: "
	// damagedPart is for a reason without the ID of a document. Every other reason without one is about the whole collection.
	damagedPart = ": a part of the collection, and nobody knows which documents were in it"
)

// reasonFor leaves out why something is not readable, because that can have a part of the content in it. Whoever reads the documents
// there gets the whole error. The reasons come from the main copy as text.
func reasonFor(document replication.NotCopied) string {
	reason, unreadable := textWithoutPaths(document.Reason), opendivdb.ErrUnreadable.Error()
	if !strings.Contains(reason, unreadable) {
		return reason
	}
	if document.ID == "" {
		unreadable += damagedPart
	}
	if strings.HasPrefix(reason, inTheBackup) {
		return inTheBackup + unreadable
	}
	return unreadable
}

// addUpToDate never delays the line for the first time, because somebody can wait for it before a switch-over. Later ones follow
// the lines about the connection.
func (l *statusLog) addUpToDate(status replication.Status, now time.Time) {
	if status.UpToDate.After(l.upToDate) {
		l.upToDate = status.UpToDate
	}
	switch isLogged := l.connection == l.loggedConnection && l.interruptions == 0; {
	case !l.connection.works || !status.UpToDate.After(l.notUpToDate):
	case !l.wasUpToDate:
		l.log.Info("up to date for the first time since the start", "not_copied", status.NotCopiedCount)
		l.wasUpToDate, l.saysUpToDate = true, true
	case isLogged && !l.saysUpToDate:
		l.log.Info("up to date again", "not_copied", status.NotCopiedCount)
		l.saysUpToDate = true
	}
	if now.Sub(l.upToDate) <= longestBehind || now.Sub(l.warned) <= longestBehind {
		return
	}
	attributes := []any{"for", now.Sub(l.upToDate).Round(time.Second)}
	if status.Problem != nil {
		attributes = append(attributes, "problem", textWithoutPaths(status.Problem))
	}
	l.log.Warn("not up to date for more than an hour", attributes...)
	l.warned, l.notUpToDate, l.saysUpToDate = now, now, false
}
