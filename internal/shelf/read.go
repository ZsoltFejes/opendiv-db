package shelf

import (
	"cmp"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// DamageError reports documents that cannot be read. It is an ErrUnreadable.
type DamageError struct {
	// ID is the only document that is affected. If it is empty, these are all from hash First to hash Last that can be found in no
	// other way.
	ID          string
	First, Last uint64
	// Files are the numbers of the damaged files, if it is known that the damage is in more than one document.
	Files []uint64
	// IsInUse says that no other file has taken the place of the last one of Files yet, so new versions of the documents can still go there.
	IsInUse bool
	// Reason can be nil.
	Reason error
}

func (e *DamageError) Error() string {
	what := fmt.Sprintf("%v: %s", ErrUnreadable, e.ID)
	if e.ID == "" {
		what = fmt.Sprintf("documents with hashes from %016x to %016x are unreadable", e.First, e.Last)
	}
	if e.Reason != nil {
		return fmt.Sprintf("%s: %v", what, e.Reason)
	}
	return what
}

// Is reports whether target is ErrUnreadable.
func (e *DamageError) Is(target error) bool { return target == ErrUnreadable }

func (e *DamageError) Unwrap() error { return e.Reason }

// rangeDamage reports that everything that the file does not have can be lost.
func (m *member) rangeDamage(reason error) *DamageError {
	first, last := m.part.Range()
	return &DamageError{First: first, Last: last, Files: m.damaged, Reason: reason}
}

// explain turns an error of a data file into one of this package.
func (s *Shelf) explain(from *member, id string, err error) error {
	var damage *DamageError
	switch {
	case errors.As(err, &damage) || errors.Is(err, ErrUnavailable):
		return err // It is explained already.
	case errors.Is(err, record.ErrNewerVersion):
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	case errors.Is(err, record.ErrBodyDamaged):
		return &DamageError{ID: id, Reason: err}
	case errors.Is(err, record.ErrDamaged):
		damage = from.rangeDamage(err)
		damage.Files, damage.IsInUse = append(slices.Clone(damage.Files), from.file.Header().Number), true
		return damage
	}
	return err
}

// Read returns a document, ErrNotFound if there is none, or a DamageError.
func (s *Shelf) Read(id string) (Document, error) {
	hash := part.Hash(id)
	for attempt := (followAttempt{}); ; {
		source, err := s.members.Load().find(hash)
		if err != nil {
			return Document{}, err
		}
		stored, state, err := source.file.Read(id)
		s.settings.Budget.update(s, source.file)
		if err != nil && !s.isCurrent(source) {
			continue // Other files have its documents now, or the collection was closed.
		}
		if attempt.follow(s, source, err) {
			continue
		}
		if err != nil {
			return Document{}, attempt.explain(s, source, id, err)
		}
		return source.result(id, stored, state)
	}
}

func (m *member) result(id string, stored record.Stored, state datafile.State) (Document, error) {
	switch state {
	case datafile.Missing:
		return Document{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	case datafile.Unreadable:
		return Document{}, &DamageError{ID: id}
	case datafile.Unknown:
		return Document{}, m.rangeDamage(nil)
	}
	return Document{ID: stored.ID, Time: stored.Time, Data: stored.Body}, nil
}

// Scan calls visit with all documents in no particular order. Those that are changed meanwhile can be in their earlier or later
// state. It calls ended before each document, ends with the first error of either function, and with a DamageError if anything is
// unreadable. Visit must not use the Shelf.
func (s *Shelf) Scan(ended func() error, visit func(document Document) error) error {
	for first, attempt := uint64(0), (followAttempt{}); ; {
		source, err := s.members.Load().find(first)
		if err != nil {
			return err
		}
		if err := ended(); err != nil {
			return err
		}
		if len(source.damaged) > 0 {
			return source.rangeDamage(nil)
		}
		isStarted := false
		err = source.file.Each(func(stored record.Stored, err error) error {
			isStarted = true
			if err := ended(); err != nil {
				return err
			}
			if err != nil {
				return s.explain(source, stored.ID, err)
			}
			if stored.Kind == record.Unreadable {
				return &DamageError{ID: stored.ID}
			}
			return visit(Document{ID: stored.ID, Time: stored.Time, Data: stored.Body})
		})
		s.settings.Budget.update(s, source.file)
		if err != nil && !isStarted && !s.isCurrent(source) {
			continue
		}
		if !isStarted && attempt.follow(s, source, err) {
			continue
		}
		if err != nil {
			return attempt.explain(s, source, "", err)
		}
		_, last := source.part.Range()
		if last == math.MaxUint64 {
			return nil
		}
		first, attempt = last+1, followAttempt{}
	}
}

// Count returns how many documents there are, also those that are unreadable. It returns an error if a data file is damaged, because nobody
// knows then how many it had. It calls ended before each file, and ends with its error.
func (s *Shelf) Count(ended func() error) (count int, err error) {
	for first := uint64(0); ; {
		source, err := s.members.Load().find(first)
		if err == nil {
			err = ended()
		}
		if err == nil && len(source.damaged) > 0 {
			err = source.rangeDamage(nil)
		}
		if err != nil {
			return 0, err
		}
		ids, err := source.file.IDs()
		s.settings.Budget.update(s, source.file)
		if err != nil && !s.isCurrent(source) {
			continue // Other files have its documents now, or the collection was closed.
		}
		if err != nil {
			return 0, s.explain(source, "", err)
		}
		count += len(ids)
		_, last := source.part.Range()
		if last == math.MaxUint64 {
			return count, nil
		}
		first = last + 1
	}
}

// place is the position of a document in the order of After.
type place struct {
	hash uint64
	id   string
}

func comparePlaces(one, other place) int {
	return cmp.Or(cmp.Compare(one.hash, other.hash), cmp.Compare(one.id, other.id))
}

// After returns all documents behind a place, in the order of the hashes of their IDs, and of the IDs themselves if hashes are equal.
// Every DamageError comes in place of the documents that it is about, or before the other documents of its range. Any other error is
// the last thing that comes. The collection can be used meanwhile.
func (s *Shelf) After(hash uint64, id string) iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		after := place{hash, id}
		for first, attempt := hash, (followAttempt{}); ; {
			source, err := s.members.Load().find(first)
			if err != nil {
				yield(Document{}, err)
				return
			}
			ids, err := source.file.IDs()
			s.settings.Budget.update(s, source.file)
			if err != nil && !s.isCurrent(source) {
				continue
			}
			if attempt.follow(s, source, err) {
				continue
			}
			var damage *DamageError
			if err != nil {
				if err = attempt.explain(s, source, "", err); !errors.As(err, &damage) {
					yield(Document{}, err)
					return
				}
			} else if len(source.damaged) > 0 {
				damage = source.rangeDamage(nil)
			}
			if damage != nil && !yield(Document{}, damage) {
				return
			}
			if !s.yieldAfter(after, ids, yield) {
				return
			}
			_, last := source.part.Range()
			if last == math.MaxUint64 {
				return
			}
			first, attempt = last+1, followAttempt{}
		}
	}
}

// yieldAfter returns false if nothing else must follow.
func (s *Shelf) yieldAfter(after place, ids []string, yield func(Document, error) bool) bool {
	places := make([]place, 0, len(ids))
	for _, id := range ids {
		if found := (place{part.Hash(id), id}); comparePlaces(found, after) > 0 {
			places = append(places, found)
		}
	}
	slices.SortFunc(places, comparePlaces)
	for _, next := range places {
		document, err := s.Read(next.id)
		if errors.Is(err, ErrNotFound) {
			continue // It was deleted meanwhile.
		}
		isDamage := errors.Is(err, ErrUnreadable)
		if err != nil && !isDamage {
			yield(Document{}, err)
			return false
		}
		if !yield(document, err) {
			return false
		}
	}
	return true
}
