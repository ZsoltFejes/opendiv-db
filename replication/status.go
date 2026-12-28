package replication

import (
	"cmp"
	"maps"
	"slices"
	"sync"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// mostNamed is how many documents that were not copied a Status names.
const mostNamed = 100

// Status says how well a Backup follows the main copy.
type Status struct {
	// Connected says whether the main copy answers.
	Connected bool
	// UpToDate is when the backup last heard that it has every change. While all is well, that is at most about 30 s ago. After
	// the main copy was started again, it stays as it is until both copies were compared. In a new Backup, it is zero until then.
	UpToDate time.Time
	// Problem is why nothing is copied at the moment, or nil. Run keeps trying unless it returned.
	Problem error
	// NotCopiedCount is the number of documents and collections that the backup does not have as they are on the main copy,
	// although everything else is copied. NotCopied has the first 100 of them by name.
	NotCopiedCount int
	NotCopied      []NotCopied
}

// NotCopied is a document that could not be copied. The backup keeps the version that it had. If ID is empty, it is a whole
// collection.
type NotCopied struct {
	Collection, ID string
	Reason         error
}

// statusBoard has the current status. It is safe for concurrent use.
type statusBoard struct {
	mutex     sync.Mutex
	connected bool
	upToDate  time.Time
	problem   error
	notCopied map[opendivdb.DocumentName]report
	// round is the number of the comparison that started last.
	round int
}

// report is why a document is not copied, and the round in which that was found.
type report struct {
	reason error
	round  int
}

func (b *statusBoard) status() Status {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	names := slices.SortedFunc(maps.Keys(b.notCopied), func(one, other opendivdb.DocumentName) int {
		return cmp.Or(cmp.Compare(one.Collection, other.Collection), cmp.Compare(one.ID, other.ID))
	})
	status := Status{Connected: b.connected, UpToDate: b.upToDate, Problem: b.problem, NotCopiedCount: len(names)}
	for _, name := range names[:min(len(names), mostNamed)] {
		status.NotCopied = append(status.NotCopied, NotCopied{Collection: name.Collection, ID: name.ID, Reason: b.notCopied[name].reason})
	}
	return status
}

func (b *statusBoard) setConnected(connected bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.connected = connected
}

// setProblem records why nothing is copied.
func (b *statusBoard) setProblem(problem error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.problem = problem
}

func (b *statusBoard) setUpToDate() {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.upToDate = time.Now()
}

func (b *statusBoard) reportNotCopied(name opendivdb.DocumentName, reason error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.notCopied[name] = report{reason: reason, round: b.round}
}

// reportSame records that the backup has the document as it is on the main copy, or that neither has it.
func (b *statusBoard) reportSame(name opendivdb.DocumentName) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	delete(b.notCopied, name)
}

// startRound is called when a comparison starts.
func (b *statusBoard) startRound() {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.round++
}

// endRound is called when a comparison is complete. It drops the reports of earlier rounds, because the comparison would have
// found the same reason again.
func (b *statusBoard) endRound() {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	maps.DeleteFunc(b.notCopied, func(_ opendivdb.DocumentName, report report) bool { return report.round < b.round })
}
