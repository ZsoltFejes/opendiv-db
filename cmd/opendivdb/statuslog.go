package main

import (
	"log/slog"
	"strings"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/replication"
)

const (
	// statusInterval is the time between two looks at the status. Every interruption lasts at least a second, so none is missed.
	statusInterval = 500 * time.Millisecond
	// longestBehind is how long the backup may not be up to date without a warning, and the time between two warnings.
	longestBehind = time.Hour
	// notCopiedPause is the shortest time between two reports of documents that could not be copied. During a comparison, their
	// number can grow with each look.
	notCopiedPause = time.Minute
	// mostListed is how many of them a report names.
	mostListed = 10
)

// statusLog writes what changes in the status of a backup. One goroutine at a time can use it.
type statusLog struct {
	log *slog.Logger
	// works says that the last line about the connection was a good one. If it was not, problem is what it said.
	works   bool
	problem string
	// wasUpToDate says that the backup was up to date since the start, and isUpToDate that this is the last that the log says.
	wasUpToDate, isUpToDate bool
	// Only a later time than notUpToDate shows that the backup is up to date again.
	notUpToDate time.Time
	// upToDate is when the backup was up to date the last time, or the time of the start.
	upToDate time.Time
	warned   time.Time

	notCopied         int
	notCopiedReported time.Time
}

func newStatusLog(log *slog.Logger, started time.Time) *statusLog {
	return &statusLog{log: log, upToDate: started}
}

// follow looks at the status again and again until ended is closed. The package replication does not tell when it changes. In the
// end, it writes at once which documents could not be copied, because the backup may be promoted next.
func (l *statusLog) follow(status func() replication.Status, ended <-chan struct{}) {
	ticker := time.NewTicker(statusInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.add(status(), time.Now())
		case <-ended:
			l.notCopiedReported = time.Time{}
			l.addNotCopied(status(), time.Now())
			return
		}
	}
}

// add writes what is different in a status, which is the current one at the time now.
func (l *statusLog) add(status replication.Status, now time.Time) {
	l.addProblem(status, now)
	l.addNotCopied(status, now)
	l.addUpToDate(status, now)
}

// addProblem does not write anything when the connection is lost without a problem: the problem follows at once, unless the
// program stops.
func (l *statusLog) addProblem(status replication.Status, now time.Time) {
	switch {
	case status.Problem != nil:
		if problem := status.Problem.Error(); l.works || problem != l.problem {
			l.log.Warn("nothing can be copied at the moment", "problem", problem)
			l.works, l.problem = false, problem
			l.isUpToDate, l.notUpToDate = false, now
		}
	case status.Connected && !l.works:
		l.log.Info("connected to the main copy")
		l.works = true
	}
}

func (l *statusLog) addNotCopied(status replication.Status, now time.Time) {
	count := status.NotCopiedCount
	if count == l.notCopied || !l.notCopiedReported.IsZero() && now.Sub(l.notCopiedReported) < notCopiedPause {
		return
	}
	l.notCopied, l.notCopiedReported = count, now
	if count == 0 {
		l.log.Info("there are no documents any more that could not be copied", "count", count)
		return
	}
	listed := status.NotCopied[:min(len(status.NotCopied), mostListed)]
	l.log.Warn("some documents could not be copied", "count", count, "listed", len(listed))
	for _, document := range listed {
		attributes := []any{"collection", document.Collection}
		if document.ID != "" { // Otherwise it is the whole collection.
			attributes = append(attributes, "id", document.ID)
		}
		l.log.Warn("not copied", append(attributes, "reason", reasonFor(document))...)
	}
}

// reasonFor leaves out why a document is not readable, because that can have a part of its content in it. Whoever reads the document
// on the main copy gets the whole error. The reasons come from there as text.
func reasonFor(document replication.NotCopied) string {
	reason, unreadable := document.Reason.Error(), opendivdb.ErrUnreadable.Error()
	if strings.Contains(reason, unreadable) {
		return unreadable
	}
	return reason
}

func (l *statusLog) addUpToDate(status replication.Status, now time.Time) {
	if status.UpToDate.After(l.upToDate) {
		l.upToDate = status.UpToDate
	}
	switch {
	case !l.works || l.isUpToDate || !status.UpToDate.After(l.notUpToDate):
	case l.wasUpToDate:
		l.log.Info("up to date again", "not_copied", status.NotCopiedCount)
		l.isUpToDate = true
	default:
		l.log.Info("up to date for the first time since the start", "not_copied", status.NotCopiedCount)
		l.isUpToDate, l.wasUpToDate = true, true
	}
	if now.Sub(l.upToDate) <= longestBehind || now.Sub(l.warned) <= longestBehind {
		return
	}
	attributes := []any{"for", now.Sub(l.upToDate).Round(time.Second)}
	if status.Problem != nil {
		attributes = append(attributes, "problem", status.Problem)
	}
	l.log.Warn("not up to date for more than an hour", attributes...)
	l.warned = now
	l.isUpToDate, l.notUpToDate = false, now
}
