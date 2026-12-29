package main

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/replication"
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
	upToDate := log.at(4 * time.Second)
	log.expect(replication.Status{UpToDate: upToDate}, 5*time.Second)
	log.expect(replication.Status{UpToDate: upToDate, Problem: errRefused}, 6*time.Second, refusedLine)
	log.expect(replication.Status{UpToDate: upToDate, Problem: errors.New("no space left on device")}, 7*time.Second,
		`level=WARN msg="nothing can be copied at the moment" problem="no space left on device"`)
	// The main copy was started again, so both copies have to be compared before the backup is up to date.
	log.expect(replication.Status{Connected: true, UpToDate: upToDate}, 8*time.Second, connectedLine)
	log.expect(replication.Status{Connected: true, UpToDate: upToDate}, 9*time.Second)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(10 * time.Second)}, 10*time.Second, againLine)

	// The status has the new time a moment before the problem is gone.
	log.expect(replication.Status{UpToDate: log.at(10 * time.Second), Problem: errRefused}, 11*time.Second, refusedLine)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(12 * time.Second), Problem: errRefused}, 12*time.Second)
	log.expect(replication.Status{Connected: true, UpToDate: log.at(12 * time.Second)}, 13*time.Second, connectedLine, againLine)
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

func TestNotCopied(t *testing.T) {
	const some = `level=WARN msg="some documents could not be copied" `
	document := func(number int) string {
		return fmt.Sprintf(`level=WARN msg="not copied" collection=Fruits id=%03d reason="a reason"`, number)
	}
	log := newStatusTest(t)
	log.expect(notCopied(0), 0, connectedLine)
	log.expect(notCopied(2), time.Second, some+"count=2 listed=2", document(0), document(1))
	log.expect(notCopied(2), 2*time.Second)
	// During a comparison, the number can grow each time.
	log.expect(notCopied(50), 3*time.Second)
	log.expect(notCopied(4000), time.Minute)
	wanted := []string{some + "count=5000 listed=10"}
	for number := range 10 {
		wanted = append(wanted, document(number))
	}
	log.expect(notCopied(5000), 61*time.Second, wanted...)
	log.expect(notCopied(5000), 10*time.Minute)
	upToDate := notCopied(5000)
	upToDate.UpToDate = log.at(11 * time.Minute)
	log.expect(upToDate, 11*time.Minute, `level=INFO msg="up to date for the first time since the start" not_copied=5000`)
	none := notCopied(0)
	none.UpToDate = upToDate.UpToDate
	log.expect(none, 12*time.Minute, `level=INFO msg="there are no documents any more that could not be copied" count=0`)
}

// The error of a damaged file can have a part of its content in it.
func TestReasonHasNoContent(t *testing.T) {
	log := newStatusTest(t)
	log.expect(replication.Status{Connected: true, NotCopiedCount: 2, NotCopied: []replication.NotCopied{
		{Collection: "Fruits", ID: "apple", Reason: fmt.Errorf("%w: Fruits/apple: invalid character 'c'", opendivdb.ErrUnreadable)},
		{Collection: "Herbs", Reason: errors.New("the folder is gone")},
	}}, 0, connectedLine,
		`level=WARN msg="some documents could not be copied" count=2 listed=2`,
		`level=WARN msg="not copied" collection=Fruits id=apple reason="document is not readable"`,
		`level=WARN msg="not copied" collection=Herbs reason="the folder is gone"`)
}

// The main copy says at its end that the log of the backup has every document that is missing. So the last ones must not wait.
func TestNotCopiedAtTheEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := newStatusTest(t)
		current := notCopied(1)
		ended := make(chan struct{})
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			log.follow(func() replication.Status { return current }, ended)
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		current = notCopied(2)
		close(ended)
		<-returned
		for _, wanted := range []string{"count=1 listed=1", "count=2 listed=2", "id=001"} {
			if found := log.printed.lines(wanted); len(found) != 1 {
				t.Errorf("%d lines have %q. The log is:\n%s", len(found), wanted, log.printed)
			}
		}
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
