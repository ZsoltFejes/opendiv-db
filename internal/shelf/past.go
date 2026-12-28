package shelf

import (
	"bytes"
	"fmt"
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
	// damaged are the data files that others follow. Such a file can have writes that got lost in a power failure before their
	// numbers were used again, because nobody cuts it back.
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
	for _, content := range journals {
		if content.Start != nil {
			p.starts = append(p.starts, *content.Start)
			p.flushed = max(p.flushed, content.Proven)
			p.describe(content.Start.Files)
		}
		for _, r := range content.Records {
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

// latest returns the last state that can be reached from the start of a journal without a missing write. If there are several ways to
// it, the longest one counts, because the writes on it can be the only copies of what a data file had. Latest reports false if no list
// of data files can be reached.
func (p *past) latest() (latest state, found bool) {
	for _, start := range p.starts {
		reached := p.walk(start)
		isBetter := reached.last > latest.last || reached.last == latest.last && reached.start.First <= latest.start.First
		if reached.files != nil && (!found || isBetter) {
			latest, found = reached, true
		}
	}
	return latest, found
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
		if _, isKnown := p.writes[number]; !isKnown {
			return false
		}
	}
	return true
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

// lastOfEach returns the last write of each document of a part, up to a number and in the order of the numbers. It ends at the first
// write that is missing, because that can be a newer version of any older one.
func (p *past) lastOfEach(wanted part.Part, last uint64) []record.Record {
	var found []record.Record
	seen := make(map[string]bool)
	for number := last; ; number-- {
		r, isKnown := p.writes[number]
		if !isKnown {
			slices.Reverse(found)
			return found
		}
		if isIn(wanted, r) && !seen[r.ID] {
			seen[r.ID] = true
			found = append(found, r)
		}
	}
}

// isIn reports whether a record is a write to a document of the part.
func isIn(wanted part.Part, r record.Record) bool {
	return (r.Kind == record.Document || r.Kind == record.Deletion) && wanted.Covers(part.Hash(r.ID))
}
