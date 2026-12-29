package protocol

import (
	"bytes"
	"fmt"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// Message tells a subscriber about the result of a query. It is either a problem, or a complete result, or the
// difference to the result before.
type Message struct {
	// Complete says that Changed has all documents and that the result before does not matter.
	Complete bool `json:"complete,omitempty"`
	// Removed has the IDs of the documents that are gone.
	Removed []string `json:"removed,omitempty"`
	// Changed has the documents that were added or written again, from the first position to the last.
	Changed []Placed `json:"changed,omitempty"`
	// Problem says why the query failed. The message after it is a complete result or another problem.
	Problem *Problem `json:"error,omitempty"`
}

// Placed is a document and its position in the result that it belongs to. The first position is 0.
type Placed struct {
	Position int      `json:"position"`
	Document Document `json:"document"`
}

// Difference returns the message that turns previous into current. It is the complete result if previous is nil, which
// means that there is none, if documents that did not change are in another order, or if an ID appears twice. The message
// shares the data of the documents with current.
func Difference(previous, current []opendivdb.Document) Message {
	if previous == nil {
		return completeResult(current)
	}
	previousPositions := make(map[string]int, len(previous))
	for position, document := range previous {
		previousPositions[document.ID] = position
	}
	if len(previousPositions) < len(previous) {
		return completeResult(current)
	}

	var message Message
	currentIDs := make(map[string]struct{}, len(current))
	lastUnchanged := -1 // the position in previous
	for position, document := range current {
		currentIDs[document.ID] = struct{}{}
		previousPosition, found := previousPositions[document.ID]
		if !found || !SameVersion(previous[previousPosition], document) {
			message.Changed = append(message.Changed, Placed{Position: position, Document: DocumentOf(document)})
			continue
		}
		if previousPosition < lastUnchanged {
			return completeResult(current)
		}
		lastUnchanged = previousPosition
	}
	if len(currentIDs) < len(current) {
		return completeResult(current)
	}
	for _, document := range previous {
		if _, found := currentIDs[document.ID]; !found {
			message.Removed = append(message.Removed, document.ID)
		}
	}
	return message
}

func completeResult(documents []opendivdb.Document) Message {
	message := Message{Complete: true}
	for position, document := range documents {
		message.Changed = append(message.Changed, Placed{Position: position, Document: DocumentOf(document)})
	}
	return message
}

// SameVersion reports whether the names, times and data of two documents are the same.
func SameVersion(first, second opendivdb.Document) bool {
	return first.Collection == second.Collection && first.ID == second.ID && first.UpdatedAt.Equal(second.UpdatedAt) && bytes.Equal(first.Data, second.Data)
}

// Apply returns the result after previous, which stays as it is. The two share the data of documents that did not change.
// If the message is a problem, Apply returns its error. If the message does not fit to previous, Apply returns
// ErrInvalidMessage. Nil means that there is no result before, so only a complete result fits to it. The result is
// never nil, also if it is empty.
func (m Message) Apply(previous []opendivdb.Document) ([]opendivdb.Document, error) {
	if m.Problem != nil {
		return nil, m.Problem.Err()
	}
	unchanged, err := m.unchanged(previous)
	if err != nil {
		return nil, err
	}
	result := make([]opendivdb.Document, 0, len(unchanged)+len(m.Changed))
	for _, changed := range m.Changed {
		// The documents before this one are in the result or are the next unchanged ones.
		between := changed.Position - len(result)
		if between < 0 || between > len(unchanged) {
			return nil, fmt.Errorf("%w: document %q cannot be at position %d", ErrInvalidMessage, changed.Document.ID, changed.Position)
		}
		result = append(result, unchanged[:between]...)
		result = append(result, changed.Document.Restore())
		unchanged = unchanged[between:]
	}
	return append(result, unchanged...), nil
}

// unchanged returns the documents of previous that the message neither removes nor replaces.
func (m Message) unchanged(previous []opendivdb.Document) ([]opendivdb.Document, error) {
	if m.Complete {
		if len(m.Removed) > 0 {
			return nil, fmt.Errorf("%w: a complete result removes documents", ErrInvalidMessage)
		}
		return nil, nil
	}
	if previous == nil {
		return nil, fmt.Errorf("%w: a difference without a result before", ErrInvalidMessage)
	}
	// gone has the IDs that must not stay, and whether the message removes them for good.
	gone := make(map[string]bool, len(m.Changed)+len(m.Removed))
	for _, changed := range m.Changed {
		gone[changed.Document.ID] = false
	}
	for _, id := range m.Removed {
		gone[id] = true
	}
	if len(gone) < len(m.Changed)+len(m.Removed) {
		return nil, fmt.Errorf("%w: it names a document twice", ErrInvalidMessage)
	}
	var removedCount int
	unchanged := make([]opendivdb.Document, 0, len(previous))
	for _, document := range previous {
		removed, found := gone[document.ID]
		if !found {
			unchanged = append(unchanged, document)
		} else if removed {
			removedCount++
		}
	}
	if removedCount != len(m.Removed) {
		return nil, fmt.Errorf("%w: a removed document was not in the result before", ErrInvalidMessage)
	}
	return unchanged, nil
}
