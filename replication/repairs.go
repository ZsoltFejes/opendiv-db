package replication

import (
	"slices"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// repairs finds out for which damaged parts of the backup a comparison brought every document again that the main copy has. If there is any
// doubt, a part stays damaged, because the next comparison can repair it.
type repairs struct {
	// parts are the damaged ones that the comparison knew when it began to read them. So nothing that it knows about their documents is
	// from before the damage.
	parts []*opendivdb.DamageError
	// listed has the collections of which the main copy listed everything.
	listed map[string]bool
	// unreadable are the damaged parts of the main copy.
	unreadable []*opendivdb.DamageError
	// doubtful are the documents that the backup may not have as they are on the main copy.
	doubtful map[opendivdb.DocumentName]bool
}

func newRepairs() *repairs {
	return &repairs{listed: make(map[string]bool), doubtful: make(map[opendivdb.DocumentName]bool)}
}

// begin is called when the comparison begins to read a part that is damaged in the backup. If it was interrupted and begins again, the
// damage can have become larger. Only what was damaged the first time counts, or a part could look complete that lost something since.
func (r *repairs) begin(part *opendivdb.DamageError) {
	if !overlapsAny(part, r.parts) {
		r.parts = append(r.parts, part)
	}
}

// doubt is called when the backup may not have a document as it is on the main copy.
func (r *repairs) doubt(name opendivdb.DocumentName) { r.doubtful[name] = true }

// trust is called when the backup has the document as it is on the main copy, or neither has it.
func (r *repairs) trust(name opendivdb.DocumentName) { delete(r.doubtful, name) }

// complete returns the parts of which the backup has everything that the main copy has.
func (r *repairs) complete() []*opendivdb.DamageError {
	var complete []*opendivdb.DamageError
	for _, part := range r.parts {
		if r.listed[part.Collection] && !overlapsAny(part, r.unreadable) && !r.hasDoubt(part) {
			complete = append(complete, part)
		}
	}
	return complete
}

func (r *repairs) hasDoubt(part *opendivdb.DamageError) bool {
	for name := range r.doubtful {
		if isInPart(name, part) {
			return true
		}
	}
	return false
}

func isInPart(name opendivdb.DocumentName, part *opendivdb.DamageError) bool {
	hash := opendivdb.PlaceOf(name.ID).Hash
	return name.Collection == part.Collection && part.First <= hash && hash <= part.Last
}

func overlapsAny(part *opendivdb.DamageError, others []*opendivdb.DamageError) bool {
	return slices.ContainsFunc(others, func(other *opendivdb.DamageError) bool {
		return other.Collection == part.Collection && other.First <= part.Last && part.First <= other.Last
	})
}
