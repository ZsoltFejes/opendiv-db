package shelf

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// past is what the files of a collection say about its writes.
type past struct {
	starts []journal.Start
	// writes has the records by their numbers. Most of them are in a journal and in a data file, so one of the two can be damaged.
	writes       map[uint64]record.Record
	lists        map[uint64][]journal.FileInfo
	replacements map[uint64]journal.Replacement
	// files has the salts of the data files that the journals describe.
	files map[uint64][]byte
	// replaced are the data files that others took the place of. They have copies of what the journals have.
	replaced map[uint64]bool
	// damaged are the data files that others follow, or that a recovery found damaged before it was interrupted. Such a file can have
	// writes that got lost in a power failure before their numbers were used again, because nobody cuts it back.
	damaged map[uint64]bool
	// flushed is the last write that was known to be on the drive when any of the records was written.
	flushed uint64
}

// newPast returns what is in the journals, which are in the order of their numbers.
func newPast(journals []journal.Content) (*past, error) {
	p := &past{
		writes: make(map[uint64]record.Record), lists: make(map[uint64][]journal.FileInfo),
		replacements: make(map[uint64]journal.Replacement), files: make(map[uint64][]byte),
		replaced: make(map[uint64]bool), damaged: make(map[uint64]bool),
	}
	p.flushed = copied(journals)
	for _, content := range journals {
		if content.Start != nil {
			p.starts = append(p.starts, *content.Start)
			p.flushed = max(p.flushed, content.Proven)
			p.describe(content.Start.Files)
			for _, number := range content.Start.Damaged {
				p.damaged[number] = true
			}
		}
		for _, r := range content.Records {
			if r.Kind == record.Closed {
				// It is no write. The next one takes its place and its number.
				p.see(r)
				continue
			}
			if err := p.add(r); err != nil {
				return nil, err
			}
			if err := p.decode(r); err != nil {
				return nil, err
			}
		}
	}
	return p, nil
}

// copied returns the last write that the journals must have because an interrupted recovery began to copy it. That matters only if none of
// the journals from which it copied can be read, because then they were damaged, and the writes that they had are missing. If one of them can
// be read, what that says about itself counts, because a power failure can have taken writes away after they were copied. For the same
// reason, the last of several interrupted recoveries counts.
//
// So there is a limit. If the power fails, and the last writes of a journal are damaged too, that can go unnoticed. It looks the same as if
// they had never been on the drive.
func copied(journals []journal.Content) (last uint64) {
	for _, content := range journals {
		switch {
		case content.Start == nil:
		case content.Proven >= content.Start.Copied:
			return 0
		default:
			last = content.Start.Copied
		}
	}
	return last
}

func (p *past) describe(files []journal.FileInfo) {
	for _, info := range files {
		p.files[info.Number] = info.Salt
		for _, number := range info.Damaged {
			p.damaged[number] = true
		}
	}
}

// decode reads the records that say which data files there are.
func (p *past) decode(r record.Record) error {
	switch r.Kind {
	case record.List:
		files, err := journal.Files(r)
		if err != nil {
			return err
		}
		p.lists[r.Number] = files
		p.describe(files)
	case record.Replaced:
		replacement, err := journal.ReplacementOf(r)
		if err != nil {
			return err
		}
		p.replacements[r.Number] = replacement
		p.replaced[replacement.Old] = true
		p.describe(replacement.New)
	}
	return nil
}

// add adds a write unless it is known already.
func (p *past) add(r record.Record) error {
	isKnown, err := p.knows(r)
	if err == nil && !isKnown {
		p.writes[r.Number] = r
	}
	return err
}

// knows returns an error if another write is known by the same number. One of the two is not from this collection as it is now, and
// nobody can say which.
func (p *past) knows(r record.Record) (bool, error) {
	p.see(r)
	known, isKnown := p.writes[r.Number]
	if isKnown && !isSameWrite(known, r) {
		return true, fmt.Errorf("%w: there are two different writes with the number %d", record.ErrDamaged, r.Number)
	}
	return isKnown, nil
}

// see notes what a record says about others.
func (p *past) see(r record.Record) { p.flushed = max(p.flushed, r.Proven) }

func isSameWrite(one, other record.Record) bool {
	return one.Kind == other.Kind && one.ID == other.ID && one.Time.Equal(other.Time) && bytes.Equal(one.Body, other.Body)
}

// isPartOf reports whether a data file belongs to the collection as the journals describe it. Others are left over from something
// that was interrupted.
func (p *past) isPartOf(number uint64) bool {
	_, isDescribed := p.files[number]
	return isDescribed || p.replaced[number]
}

// highest returns the highest number of a data file in the journals, whether the file exists or not.
func (p *past) highest() uint64 {
	var highest uint64
	for number := range p.files {
		highest = max(highest, number)
	}
	for number := range p.damaged {
		highest = max(highest, number)
	}
	return highest
}

// state is a collection after one of its writes.
type state struct {
	// start is that of the journal from which the state was reached.
	start journal.Start
	// files are the data files after write last. Their sizes can be older.
	files []journal.FileInfo
	last  uint64
}

// latest returns the last state that can be reached from the start of a journal without a missing write. The state has all writes directly
// before its start too, because they can be the only copies of what a data file had. Latest reports false if no list of data files can be
// reached.
func (p *past) latest() (latest state, found bool) {
	for _, start := range p.starts {
		if reached := p.walk(start); reached.files != nil && (!found || reached.last > latest.last) {
			latest, found = reached, true
		}
	}
	for _, start := range p.listStarts() {
		if reached := p.walk(start); !found || reached.last > latest.last {
			latest, found = reached, true
		}
	}
	if !found && len(p.lists) > 0 {
		// The last list says at least where to look for the writes that are missing before it.
		last := slices.Max(slices.Collect(maps.Keys(p.lists)))
		latest, found = p.walk(journal.Start{First: last, Files: p.lists[last]}), true
	}
	latest.start.First = p.firstBefore(latest.start.First)
	return latest, found
}

// listStarts returns starts from lists that need no write before them. When such a list was written, its files had everything on the
// drive. Lists with no missing write between them lead to the same state, so there is only one start for all of them.
func (p *past) listStarts() []journal.Start {
	var starts []journal.Start
	var last uint64 // is the last write that can be reached from the starts.
	for _, number := range slices.Sorted(maps.Keys(p.lists)) {
		files := p.lists[number]
		needsMore := func(info journal.FileInfo) bool { return info.Last != number-1 }
		if number <= last || slices.ContainsFunc(files, needsMore) {
			continue
		}
		starts = append(starts, journal.Start{First: number, Files: files})
		for last = number; p.hasWrite(last + 1); last++ {
		}
	}
	return starts
}

// firstBefore returns the first write from which none is missing up to a number.
func (p *past) firstBefore(number uint64) uint64 {
	for p.hasWrite(number - 1) {
		number--
	}
	return number
}

func (p *past) hasWrite(number uint64) bool {
	_, isKnown := p.writes[number]
	return isKnown
}

// walk goes from write to write until one is missing.
func (p *past) walk(start journal.Start) state {
	reached := state{start: start, files: start.Files, last: start.First - 1}
	for {
		next, isKnown := p.writes[reached.last+1]
		if !isKnown {
			return reached
		}
		reached.last++
		switch next.Kind {
		case record.List:
			reached.files = p.lists[next.Number]
		case record.Replaced:
			if reached.files != nil {
				reached.files = replaceFiles(reached.files, p.replacements[next.Number])
			}
		}
	}
}

// between returns the writes behind one number up to another, which are all known.
func (p *past) between(before, last uint64) []record.Record {
	var writes []record.Record
	for number := before + 1; number <= last; number++ {
		writes = append(writes, p.writes[number])
	}
	return writes
}

// reaches reports whether all writes behind a number are known up to the state.
func (p *past) reaches(before uint64, reached state) bool {
	for number := before + 1; number < reached.start.First; number++ {
		if !p.hasWrite(number) {
			return false
		}
	}
	return true
}

// firstMissing returns the first write that is not known and that a data file of the state needs, or the one behind the state.
func (p *past) firstMissing(reached state) uint64 {
	first := reached.last + 1
	for _, info := range reached.files {
		for number := info.Last + 1; number < min(first, reached.start.First); number++ {
			if !p.hasWrite(number) {
				first = number
			}
		}
	}
	return first
}

// replaceFiles returns the data files after a replacement. The list can have the new files already, because it can be from a later
// time than the replacement.
func replaceFiles(files []journal.FileInfo, replacement journal.Replacement) []journal.FileInfo {
	isGone := func(info journal.FileInfo) bool {
		return info.Number == replacement.Old ||
			slices.ContainsFunc(replacement.New, func(added journal.FileInfo) bool { return added.Number == info.Number })
	}
	return append(slices.DeleteFunc(slices.Clone(files), isGone), replacement.New...)
}

// writesOf returns the writes to the documents of a part up to a number. It begins behind the last write that is missing, because that
// can be a newer version of any older one. It has versions that were replaced later too, so that the journals are not the only place
// that has them. One changed byte there would look as if anything could be missing.
func (p *past) writesOf(wanted part.Part, last uint64) []record.Record {
	return slices.DeleteFunc(p.between(p.firstBefore(last+1)-1, last), func(found record.Record) bool { return !isIn(wanted, found) })
}

// changesIn returns about how much of a journal with these records are changes of documents.
func changesIn(from *journal.Journal, records []record.Record) int64 {
	if slices.ContainsFunc(records, func(r record.Record) bool { return isIn(part.Part{}, r) }) {
		return from.Size()
	}
	return 0
}

// isIn reports whether a record is a write to a document of the part.
func isIn(wanted part.Part, r record.Record) bool {
	return (r.Kind == record.Document || r.Kind == record.Deletion) && wanted.Covers(part.Hash(r.ID))
}
