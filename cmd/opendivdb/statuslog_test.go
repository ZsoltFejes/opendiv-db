package main

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
)

// statusTest gives one status after the other to a statusLog and collects the lines without their time.
type statusTest struct {
	testing.TB
	*statusLog
	printed *output
	started time.Time
}

func newStatusTest(t testing.TB) *statusTest {
	t.Helper()
	printed := &output{news: make(chan struct{})}
	withoutTime := func(_ []string, attribute slog.Attr) slog.Attr {
		if attribute.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return attribute
	}
	started := time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC)
	log := slog.New(slog.NewTextHandler(printed, &slog.HandlerOptions{ReplaceAttr: withoutTime}))
	return &statusTest{TB: t, statusLog: newStatusLog(log, started), printed: printed, started: started}
}

// at returns a time after the start.
func (s *statusTest) at(after time.Duration) time.Time { return s.started.Add(after) }

// expect adds a status and compares the lines that this leads to.
func (s *statusTest) expect(status replication.Status, after time.Duration, wanted ...string) {
	s.Helper()
	before := len(s.printed.lines())
	s.add(status, s.at(after))
	if found := s.printed.lines()[before:]; !slices.Equal(found, wanted) {
		s.Errorf("after %v, the log has\n%s\nwant\n%s", after, strings.Join(found, "\n"), strings.Join(wanted, "\n"))
	}
}

const (
	connectedLine = `level=INFO msg="connected to the main copy"`
	firstLine     = `level=INFO msg="up to date for the first time since the start" not_copied=0`
	againLine     = `level=INFO msg="up to date again" not_copied=0`
	refusedLine   = `level=WARN msg="nothing can be copied at the moment" problem="connection refused"`
)

var errRefused = errors.New("connection refused")

func TestUpToDateForTheFirstTime(t *testing.T) {
	log := newStatusTest(t)
	log.expect(replication.Status{}, 0)
	log.expect(replication.Status{Connected: true}, time.Second, connectedLine)
	// The comparison takes a while, in which the backup is connected but does not have everything.
	log.expect(replication.Status{Connected: true}, time.Minute)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(2 * time.Minute)}, 2*time.Minute, firstLine)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(3 * time.Minute)}, 3*time.Minute)
}

func TestInterruption(t *testing.T) {
	log := newStatusTest(t)
	log.expect(replication.Status{Problem: errRefused}, time.Second, refusedLine)
	log.expect(replication.Status{Problem: errRefused}, 2*time.Second)
	// While connecting again, the old problem is still there.
	log.expect(replication.Status{Connected: true, Problem: errRefused}, 3*time.Second)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(4 * time.Second)}, 4*time.Second, connectedLine, firstLine)

	// The connection is lost a moment before the status has the reason.
	upToDate := log.at(2 * time.Minute)
	log.expect(replication.Status{UpToDate: upToDate}, 2*time.Minute)
	log.expect(replication.Status{UpToDate: upToDate, Problem: errRefused}, 2*time.Minute+time.Second, refusedLine)
	log.expect(replication.Status{UpToDate: upToDate, Problem: errors.New("no space left on device")}, 4*time.Minute,
		`level=WARN msg="nothing can be copied at the moment" problem="no space left on device"`)
	// The main copy was started again, so both copies have to be compared before the backup is up to date. The end of an
	// interruption that is in the log does not wait.
	log.expect(replication.Status{Connected: true, UpToDate: upToDate}, 4*time.Minute+time.Second, connectedLine)
	log.expect(replication.Status{Connected: true, UpToDate: upToDate}, 4*time.Minute+2*time.Second)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(5 * time.Minute)}, 5*time.Minute, againLine)

	// The status has the new time a moment before the problem is gone.
	log.expect(replication.Status{UpToDate: log.at(5 * time.Minute), Problem: errRefused}, 6*time.Minute, refusedLine)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(7 * time.Minute), Problem: errRefused}, 7*time.Minute)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(7 * time.Minute)}, 8*time.Minute, connectedLine, againLine)
}

// A connection that comes and goes all the time must not fill the disk with lines.
func TestManyInterruptions(t *testing.T) {
	log := newStatusTest(t)
	good := func(after time.Duration) replication.Status {
		return replication.Status{Connected: true, UpToDate: log.at(after)}
	}
	bad := func(after time.Duration) replication.Status {
		return replication.Status{UpToDate: log.at(after - time.Second), Problem: errRefused}
	}
	log.expect(good(0), 0, connectedLine, firstLine)
	log.expect(bad(time.Second), time.Second, refusedLine)
	log.expect(good(2*time.Second), 2*time.Second, connectedLine, againLine)
	for second := 3; second < 61; second += 2 {
		log.expect(bad(time.Duration(second)*time.Second), time.Duration(second)*time.Second)
		log.expect(good(time.Duration(second+1)*time.Second), time.Duration(second+1)*time.Second)
	}
	const summary = `level=INFO msg="connected to the main copy" interruptions=29`
	log.expect(good(61*time.Second), 61*time.Second, summary, againLine)
	// The pause begins again, and in the end the connection is lost for good.
	log.expect(bad(62*time.Second), 62*time.Second)
	log.expect(good(63*time.Second), 63*time.Second)
	log.expect(bad(64*time.Second), 64*time.Second)
	log.expect(replication.Status{Problem: errors.New("no route to host")}, 90*time.Second)
	log.expect(replication.Status{Problem: errors.New("no route to host")}, 121*time.Second,
		`level=WARN msg="nothing can be copied at the moment" problem="no route to host" interruptions=2`)
	log.expect(replication.Status{Problem: errors.New("no route to host")}, 10*time.Minute)
}

// Somebody can be waiting for this line, so other lines never delay it.
func TestFirstTimeIsNotDelayed(t *testing.T) {
	log := newStatusTest(t)
	log.expect(replication.Status{Connected: true}, 0, connectedLine)
	log.expect(replication.Status{Problem: errRefused}, time.Second, refusedLine)
	log.expect(replication.Status{Connected: true}, 2*time.Second, connectedLine)
	log.expect(replication.Status{Problem: errRefused}, 3*time.Second)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(4 * time.Second)}, 4*time.Second, firstLine)
}

func TestHourlyWarning(t *testing.T) {
	const never = `level=WARN msg="not up to date for more than an hour" `
	t.Run("since the start", func(t *testing.T) {
		log := newStatusTest(t)
		log.expect(replication.Status{Problem: errRefused}, 0, refusedLine)
		log.expect(replication.Status{Problem: errRefused}, time.Hour)
		log.expect(replication.Status{Problem: errRefused}, time.Hour+time.Second, never+`for=1h0m1s problem="connection refused"`)
		log.expect(replication.Status{Problem: errRefused}, 2*time.Hour+time.Second)
		log.expect(replication.Status{Problem: errRefused}, 2*time.Hour+2*time.Second, never+`for=2h0m2s problem="connection refused"`)
	})
	t.Run("since it was up to date", func(t *testing.T) {
		log := newStatusTest(t)
		upToDate := log.at(30 * time.Minute)
		log.expect(replication.Status{Connected: true, UpToDate: upToDate}, 30*time.Minute, connectedLine, firstLine)
		log.expect(replication.Status{Connected: true, UpToDate: upToDate}, 90*time.Minute)
		// It is connected, but so many documents change that it does not catch up.
		log.expect(replication.Status{Connected: true, UpToDate: upToDate}, 91*time.Minute, never+"for=1h1m0s")
		log.expect(replication.Status{Connected: true, UpToDate: log.at(92 * time.Minute)}, 92*time.Minute, againLine)
		log.expect(replication.Status{Connected: true, UpToDate: log.at(92 * time.Minute)}, 152*time.Minute)
		log.expect(replication.Status{Connected: true, UpToDate: log.at(92 * time.Minute)}, 153*time.Minute, never+"for=1h1m0s")
	})
}

// notCopied returns a status with a number of documents that could not be copied. Like replication, it names at most 100.
func notCopied(count int) replication.Status {
	status := replication.Status{Connected: true, NotCopiedCount: count}
	for number := range min(count, 100) {
		status.NotCopied = append(status.NotCopied, replication.NotCopied{Collection: "Fruits", ID: fmt.Sprintf("%03d", number), Reason: errors.New("a reason")})
	}
	return status
}

const (
	someLine = `level=WARN msg="some documents could not be copied" `
	moreLine = `level=WARN msg="some documents could not be copied, more than are named here" `
	noneLine = `level=INFO msg="there are no documents any more that could not be copied" count=0`
)

// documentLines returns the lines for the first documents of notCopied.
func documentLines(count int) []string {
	var lines []string
	for number := range count {
		lines = append(lines, fmt.Sprintf(`level=WARN msg="not copied" collection=Fruits id=%03d reason="a reason"`, number))
	}
	return lines
}

func TestNotCopied(t *testing.T) {
	log := newStatusTest(t)
	log.expect(notCopied(0), 0, connectedLine)
	log.expect(notCopied(2), time.Second, append([]string{someLine + "count=2 listed=2"}, documentLines(2)...)...)
	log.expect(notCopied(2), 2*time.Second)
	// During a comparison, the number can grow each time.
	log.expect(notCopied(50), 3*time.Second)
	log.expect(notCopied(4000), time.Minute)
	log.expect(notCopied(5000), 61*time.Second, append([]string{moreLine + "count=5000 listed=10"}, documentLines(10)...)...)
	log.expect(notCopied(5000), 10*time.Minute)
	upToDate := notCopied(5000)
	upToDate.UpToDate = log.at(11 * time.Minute)
	log.expect(upToDate, 11*time.Minute, `level=INFO msg="up to date for the first time since the start" not_copied=5000`)
	none := notCopied(0)
	none.UpToDate = upToDate.UpToDate
	log.expect(none, 12*time.Minute, noneLine)
}

// The number stays the same, but it is about something else.
func TestOtherDocumentsAreNotCopied(t *testing.T) {
	log := newStatusTest(t)
	log.expect(notCopied(1), 0, append([]string{connectedLine, someLine + "count=1 listed=1"}, documentLines(1)...)...)
	other := notCopied(1)
	other.NotCopied[0].ID = "other"
	log.expect(other, 59*time.Second)
	log.expect(other, time.Minute, someLine+"count=1 listed=1", `level=WARN msg="not copied" collection=Fruits id=other reason="a reason"`)
	log.expect(other, 2*time.Minute)
	other.NotCopied[0].Reason = errors.New("another reason")
	log.expect(other, 3*time.Minute, someLine+"count=1 listed=1", `level=WARN msg="not copied" collection=Fruits id=other reason="another reason"`)
}

// The error of something damaged can have a part of its content in it.
func TestReasonHasNoContent(t *testing.T) {
	log := newStatusTest(t)
	log.expect(replication.Status{Connected: true, NotCopiedCount: 2, NotCopied: []replication.NotCopied{
		{Collection: "Fruits", ID: "apple", Reason: fmt.Errorf("%w: Fruits/apple: invalid character 'c'", opendivdb.ErrUnreadable)},
		{Collection: "Herbs", Reason: errors.New("the folder is gone")},
	}}, 0, connectedLine,
		`level=WARN msg="some documents could not be copied" count=2 listed=2`,
		`level=WARN msg="not copied" collection=Fruits id=apple reason="document is unreadable"`,
		`level=WARN msg="not copied" collection=Herbs reason="the folder is gone"`)
}

// Nothing of a missing collection can be used until its owner does something, so whoever watches the log for errors must see it. The
// package replication has the reasons in this form.
func TestMissingIsAnError(t *testing.T) {
	log := newStatusTest(t)
	damage := &opendivdb.DamageError{Collection: "Nuts", ID: "hazel"}
	log.expect(replication.Status{Connected: true, NotCopiedCount: 3, NotCopied: []replication.NotCopied{
		{Collection: "Fruits", Reason: replication.ErrCollectionMissing},
		{Collection: "Herbs", Reason: fmt.Errorf("in the backup: %w. Do this", opendivdb.ErrCollectionMissing)},
		{Collection: "Nuts", ID: "hazel", Reason: damage},
	}}, 0, connectedLine, someLine+"count=3 listed=3",
		fmt.Sprintf(`level=ERROR msg="not copied" collection=Fruits reason=%q`, replication.ErrCollectionMissing),
		fmt.Sprintf(`level=ERROR msg="not copied" collection=Herbs reason="in the backup: %v. Do this"`, opendivdb.ErrCollectionMissing),
		`level=WARN msg="not copied" collection=Nuts id=hazel reason="document is unreadable"`)
}

// The place of the database is a value from the settings, which no log shows.
func TestReasonHasNoPath(t *testing.T) {
	log := newStatusTest(t)
	const start = "in the backup: a damaged part of the collection could not be repaired: "
	renaming := fmt.Errorf("setting a file aside: %w", &os.LinkError{Op: "rename", Old: "/secret/a", New: "/secret/b", Err: fs.ErrPermission})
	both := errors.Join(&fs.PathError{Op: "open", Path: "/secret/a", Err: fs.ErrPermission}, &fs.PathError{Op: "close", Path: "/secret/b", Err: fs.ErrClosed})
	log.expect(replication.Status{Connected: true, NotCopiedCount: 2, NotCopied: []replication.NotCopied{
		{Collection: "Fruits", Reason: fmt.Errorf(start+"%w", renaming)},
		{Collection: "Herbs", Reason: fmt.Errorf(start+"%w", both)},
	}}, 0, connectedLine,
		`level=WARN msg="some documents could not be copied" count=2 listed=2`,
		`level=WARN msg="not copied" collection=Fruits reason="`+start+`setting a file aside: rename: permission denied"`,
		`level=WARN msg="not copied" collection=Herbs reason="`+start+`open: permission denied\nclose: file already closed"`)
}

func TestProblemHasNoPath(t *testing.T) {
	log := newStatusTest(t)
	problem := fmt.Errorf("reading the identity file: %w", &fs.PathError{Op: "open", Path: "/secret/a", Err: fs.ErrPermission})
	const line = `problem="reading the identity file: open: permission denied"`
	log.expect(replication.Status{Problem: problem}, 0, `level=WARN msg="nothing can be copied at the moment" `+line)
	log.expect(replication.Status{Problem: problem}, time.Hour+time.Second, `level=WARN msg="not up to date for more than an hour" for=1h0m1s `+line)
}

// The same collection can be there several times without an ID, for different reasons.
func TestDamagedPartsOfCollection(t *testing.T) {
	log := newStatusTest(t)
	part := func(start string, first, last uint64) replication.NotCopied {
		damage := &opendivdb.DamageError{Collection: "Fruits", First: first, Last: last}
		return replication.NotCopied{Collection: "Fruits", Reason: fmt.Errorf("%s%w", start, damage)}
	}
	loss := replication.NotCopied{Collection: "Fruits", Reason: errors.New("5 of 9 documents are missing on the main copy")}
	onMain, inBackup := part("", 0, 7), part("in the backup: ", 0, 7)
	status := func(named ...replication.NotCopied) replication.Status {
		return replication.Status{Connected: true, NotCopiedCount: len(named), NotCopied: named}
	}
	const (
		mainLine = `level=WARN msg="not copied" collection=Fruits reason="document is unreadable: a part of the collection, and nobody knows which documents were in it"`
		ownLine  = `level=WARN msg="not copied" collection=Fruits reason="in the backup: document is unreadable: a part of the collection, and nobody knows which documents were in it"`
		lossLine = `level=WARN msg="not copied" collection=Fruits reason="5 of 9 documents are missing on the main copy"`
	)
	log.expect(status(loss, onMain, inBackup), 0, connectedLine, someLine+"count=3 listed=3", lossLine, mainLine, ownLine)
	log.expect(status(loss, onMain, inBackup), 2*time.Minute)
	log.expect(status(onMain), 3*time.Minute, someLine+"count=1 listed=1", mainLine)
	log.expect(status(inBackup), 5*time.Minute, someLine+"count=1 listed=1", ownLine)
	const failed = "in the backup: a damaged part of the collection could not be repaired: "
	full := replication.NotCopied{Collection: "Fruits", Reason: fmt.Errorf(failed+"%w", syscall.ENOSPC)}
	log.expect(status(full, inBackup), 6*time.Minute, someLine+"count=2 listed=2",
		`level=WARN msg="not copied" collection=Fruits reason="`+failed+`no space left on device"`, ownLine)
	document := replication.NotCopied{Collection: "Fruits", ID: "apple", Reason: fmt.Errorf("in the backup: %w", &opendivdb.DamageError{Collection: "Fruits", ID: "apple"})}
	log.expect(status(document), 7*time.Minute, someLine+"count=1 listed=1", `level=WARN msg="not copied" collection=Fruits id=apple reason="in the backup: document is unreadable"`)
}

// expectAtEnd compares the lines with which the log ends when the last status follows shortly after another one. known is what it
// says then about the number of documents that are missing.
func expectAtEnd(t *testing.T, before, last replication.Status, known any, wanted ...string) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		t.Helper()
		log := newStatusTest(t)
		current := before
		ended, returned := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(returned)
			log.follow(func() replication.Status { return current }, ended)
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		count := len(log.printed.lines())
		current = last
		close(ended)
		<-returned
		if found := log.printed.lines()[count:]; !slices.Equal(found, wanted) {
			t.Errorf("the log ends with\n%s\nwant\n%s", strings.Join(found, "\n"), strings.Join(wanted, "\n"))
		}
		if found := log.notCopiedAtEnd(); found != known {
			t.Errorf("at the end, %v documents are not copied, want %v", found, known)
		}
	})
}

// The main copy says at its end that the end of this log names what is missing. So nothing waits then, and nothing is left out.
func TestEndOfTheLog(t *testing.T) {
	upToDate := func(status replication.Status) replication.Status {
		status.UpToDate = time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC)
		return status
	}
	t.Run("one more", func(t *testing.T) {
		expectAtEnd(t, upToDate(notCopied(1)), upToDate(notCopied(2)), 2, append([]string{someLine + "count=2 listed=2"}, documentLines(2)...)...)
	})
	t.Run("another one", func(t *testing.T) {
		other := upToDate(notCopied(1))
		other.NotCopied[0].ID = "other"
		expectAtEnd(t, upToDate(notCopied(1)), other, 1, someLine+"count=1 listed=1", `level=WARN msg="not copied" collection=Fruits id=other reason="a reason"`)
	})
	t.Run("the same, but only 10 were named", func(t *testing.T) {
		expectAtEnd(t, upToDate(notCopied(100)), upToDate(notCopied(100)), 100, append([]string{someLine + "count=100 listed=100"}, documentLines(100)...)...)
	})
	t.Run("more than the status names", func(t *testing.T) {
		expectAtEnd(t, upToDate(notCopied(101)), upToDate(notCopied(101)), 101, append([]string{moreLine + "count=101 listed=100"}, documentLines(100)...)...)
	})
	t.Run("none any more", func(t *testing.T) {
		expectAtEnd(t, upToDate(notCopied(1)), upToDate(notCopied(0)), 0, noneLine)
	})
	t.Run("none", func(t *testing.T) {
		expectAtEnd(t, upToDate(notCopied(0)), upToDate(notCopied(0)), 0)
	})
	// A backup that was started again knows what is missing only after it has compared both copies.
	t.Run("not compared", func(t *testing.T) {
		expectAtEnd(t, notCopied(0), notCopied(0), "unknown")
	})
	t.Run("connection", func(t *testing.T) {
		lost := upToDate(replication.Status{Problem: errRefused})
		expectAtEnd(t, lost, upToDate(replication.Status{Problem: errors.New("no route to host")}), 0,
			`level=WARN msg="nothing can be copied at the moment" problem="no route to host"`)
	})
}

func TestStatusLogFollows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := newStatusTest(t)
		log.statusLog = newStatusLog(log.log, time.Now())
		ended, returned := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(returned)
			log.follow(func() replication.Status { return replication.Status{Problem: errRefused} }, ended)
		}()
		time.Sleep(3*time.Hour + time.Minute)
		if lines := log.printed.lines("not up to date"); len(lines) != 3 {
			t.Errorf("there were %d warnings in three hours: %q", len(lines), lines)
		}
		close(ended)
		<-returned
	})
}
