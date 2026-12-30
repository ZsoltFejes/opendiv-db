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
	// NotCopiedCount is the number of documents, collections and damaged parts of collections that the backup does not have as
	// they are on the main copy, although everything else is copied. NotCopied has the first 100 of them by name.
	NotCopiedCount int
	NotCopied      []NotCopied
}

// NotCopied is a document that could not be copied. The backup keeps the version that it had. If ID is empty, it is a whole
// collection, or only a part of it if Reason is an opendivdb.DamageError. Reason says if that part is damaged in the backup and
// not on the main copy. The backup repairs that itself at the end of a comparison, as soon as it has everything again that the main copy has
// there. If it cannot do that because it keeps documents that are missing on the main copy, there is another entry for the whole collection,
// which says what to do. If the main copy misses the collection, Reason is ErrCollectionMissing, and if the backup
// misses it, opendivdb.ErrCollectionMissing. A deleted collection has no entry, also if its last documents before the deletion were not
// copied. It has one if the main copy removed it for ever before the backup heard of the deletion.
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
	notCopied map[subject]report
	// round is the number of the comparison that started last.
	round int
}

// subject is what was not copied: a document, a collection if ID is empty, or a damaged part of one if there are hashes too.
type subject struct {
	opendivdb.DocumentName
	first, last uint64
	// inBackup says that a part is damaged in the backup and not on the main copy.
	inBackup bool
	// isRepair says that this is about why a damaged part of the collection could not be repaired in the backup.
	isRepair bool
}

func aboutDocument(name opendivdb.DocumentName) subject { return subject{DocumentName: name} }

func aboutCollection(name string) subject {
	return subject{DocumentName: opendivdb.DocumentName{Collection: name}}
}

// aboutRepair is one subject for all parts of a collection, and another one than the collection, which can have a more important reason.
func aboutRepair(collection string) subject {
	about := aboutCollection(collection)
	about.isRepair = true
	return about
}

func aboutDamage(damage *opendivdb.DamageError, inBackup bool) subject {
	name := opendivdb.DocumentName{Collection: damage.Collection, ID: damage.ID}
	if damage.ID != "" {
		return aboutDocument(name)
	}
	return subject{DocumentName: name, first: damage.First, last: damage.Last, inBackup: inBackup}
}

func compareSubjects(one, other subject) int {
	return cmp.Or(
		cmp.Compare(one.Collection, other.Collection), cmp.Compare(one.ID, other.ID),
		cmp.Compare(one.first, other.first), cmp.Compare(one.last, other.last),
		compareFlags(one.inBackup, other.inBackup), compareFlags(one.isRepair, other.isRepair),
	)
}

// compareFlags sorts what has a flag behind what does not.
func compareFlags(one, other bool) int {
	switch {
	case one == other:
		return 0
	case one:
		return 1
	}
	return -1
}

// report is why something is not copied, and the round in which that was found.
type report struct {
	reason error
	round  int
}

func (b *statusBoard) status() Status {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	subjects := slices.SortedFunc(maps.Keys(b.notCopied), compareSubjects)
	status := Status{Connected: b.connected, UpToDate: b.upToDate, Problem: b.problem, NotCopiedCount: len(subjects)}
	for _, about := range subjects[:min(len(subjects), mostNamed)] {
		status.NotCopied = append(status.NotCopied, NotCopied{Collection: about.Collection, ID: about.ID, Reason: b.notCopied[about].reason})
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

func (b *statusBoard) reportNotCopied(about subject, reason error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.notCopied[about] = report{reason: reason, round: b.round}
}

// reportSame records that the backup has the document as it is on the main copy, or that neither has it.
func (b *statusBoard) reportSame(name opendivdb.DocumentName) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	delete(b.notCopied, aboutDocument(name))
}

// reportRepaired records that a part of a collection is no longer damaged in the backup. It can have been reported in smaller parts too.
func (b *statusBoard) reportRepaired(part *opendivdb.DamageError) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	maps.DeleteFunc(b.notCopied, func(about subject, _ report) bool {
		return about.inBackup && about.Collection == part.Collection && about.first >= part.First && about.last <= part.Last
	})
}

// forget drops everything about a collection.
func (b *statusBoard) forget(collection string) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	maps.DeleteFunc(b.notCopied, func(about subject, _ report) bool { return about.Collection == collection })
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
	maps.DeleteFunc(b.notCopied, func(_ subject, report report) bool { return report.round < b.round })
}
