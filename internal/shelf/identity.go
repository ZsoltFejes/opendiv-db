package shelf

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// identify finds out the ID of a collection that was not closed. If files of another collection are in the folder, nobody can say which are
// in the wrong place, so that is an error, which names them. It is no record.ErrDamaged, because then something would be done about it.
// Files whose header cannot be read do not count, so the ID can stay unknown. Unopened has the data files that cannot be opened just now.
// IsConfirmed says that a data file has the ID, and not only a journal, which can be the foreign file.
func (s *Shelf) identify(found foundFiles, journals []journal.Content) (unopened map[uint64]error, isConfirmed bool, err error) {
	var ids []record.CollectionID
	names := make(map[record.CollectionID][]string)
	count := func(header record.Header, name string) {
		if names[header.Collection] == nil {
			ids = append(ids, header.Collection)
		}
		names[header.Collection] = append(names[header.Collection], name)
	}
	for index, content := range journals {
		if content.Header.Kind == record.Journal { // Otherwise, it cannot be read.
			count(content.Header, journal.Name(found.journals[index]))
		}
	}
	unopened = make(map[uint64]error)
	for _, number := range found.data {
		header, err := datafile.ReadHeader(s.disk, s.folder, number, s.settings.Keys)
		switch {
		case err == nil:
			count(header, datafile.Name(number))
			isConfirmed = true
		case errors.Is(err, fs.ErrNotExist):
			unopened[number] = awayError(number)
		case errors.Is(err, record.ErrDamaged) || errors.Is(err, record.ErrWrongKey) || errors.Is(err, record.ErrNewerVersion):
		default:
			unopened[number] = err
		}
	}
	if len(ids) > 1 {
		groups := make([]string, 0, len(ids))
		for _, id := range ids {
			groups = append(groups, fmt.Sprintf("%x has %s", id, strings.Join(names[id], ", ")))
		}
		return nil, false, fmt.Errorf("there are files of %d collections in the folder: %s", len(ids), strings.Join(groups, "; "))
	}
	if len(ids) == 1 {
		s.id = ids[0]
	}
	return unopened, isConfirmed, nil
}

// hasForeign reports whether one of these data files belongs to another collection. Those that cannot be read do not count.
func (s *Shelf) hasForeign(dataFiles []uint64) bool {
	return slices.ContainsFunc(dataFiles, func(number uint64) bool {
		header, err := datafile.ReadHeader(s.disk, s.folder, number, s.settings.Keys)
		return err == nil && header.Collection != s.id
	})
}

// own returns the journals of this collection. The others are the same as journals that cannot be read.
func (s *Shelf) own(journals []journal.Content) []journal.Content {
	own := make([]journal.Content, 0, len(journals))
	for _, content := range journals {
		if content.Header.Collection == s.id {
			own = append(own, content)
		}
	}
	return own
}
