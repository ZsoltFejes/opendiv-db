package opendivdb

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math/big"
	"reflect"
	"slices"
	"time"
)

// Direction says in which direction OrderBy sorts.
type Direction string

// The directions for OrderBy.
const (
	Ascending  Direction = "ascending"
	Descending Direction = "descending"
)

// arrangement sorts the documents that match a query and decides which part of them is returned. The zero value returns
// all of them as they are.
type arrangement struct {
	order *order
	limit *int
	after *Document
}

// order says how documents are sorted.
type order struct {
	field     string
	direction Direction
}

func (a arrangement) validate() error {
	if a.limit != nil && *a.limit < 1 {
		return fmt.Errorf("%w: limit of %d", ErrInvalidFilter, *a.limit)
	}
	if a.order != nil && a.order.direction != Ascending && a.order.direction != Descending {
		return fmt.Errorf("%w: order by %q in direction %q", ErrInvalidFilter, a.order.field, a.order.direction)
	}
	if a.after == nil {
		return nil
	}
	if a.order == nil {
		return fmt.Errorf("%w: after document %s/%s without an order", ErrInvalidFilter, a.after.Collection, a.after.ID)
	}
	_, err := a.start()
	return err
}

// start returns the document given to After, which must have the field.
func (a arrangement) start() (sortedDocument, error) {
	start, found, err := newSortedDocument(*a.after, a.order.field)
	if err == nil && !found {
		err = fmt.Errorf("%w: document %s/%s has no field %q to start after", ErrInvalidFilter, a.after.Collection, a.after.ID, a.order.field)
	}
	return start, err
}

// apply must only be called if validate returns no error.
func (a arrangement) apply(documents []Document) ([]Document, error) {
	if a.order != nil {
		sorted, err := a.sort(documents)
		if err != nil {
			return nil, err
		}
		documents = sorted
	}
	if a.limit != nil && *a.limit < len(documents) {
		// Part of the slice would keep the other documents in memory.
		documents = slices.Clone(documents[:*a.limit])
	}
	return documents, nil
}

// sort returns the documents that have the field, without those up to the start.
func (a arrangement) sort(documents []Document) ([]Document, error) {
	// The start is sorted like the others, because its value takes part in deciding how texts are compared.
	entries := make([]sortedDocument, 0, len(documents)+1)
	if a.after != nil {
		start, err := a.start()
		if err != nil {
			return nil, err
		}
		entries = append(entries, start)
	}
	for _, document := range documents {
		entry, found, err := newSortedDocument(document, a.order.field)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if len(entries) > 0 && reflect.TypeOf(entry.value) != reflect.TypeOf(entries[0].value) {
			return nil, fmt.Errorf("%w: field %q of document %s/%s has another type than in document %s/%s", ErrInvalidFilter,
				a.order.field, document.Collection, document.ID, entries[0].document.Collection, entries[0].document.ID)
		}
		entries = append(entries, entry)
	}
	useTimes(entries)

	var start sortedDocument
	if a.after != nil {
		start, entries = entries[0], entries[1:]
	}
	slices.SortFunc(entries, a.order.compare)
	result := make([]Document, 0, len(entries))
	for _, entry := range entries {
		if a.after == nil || a.order.compare(entry, start) > 0 {
			result = append(result, entry.document)
		}
	}
	return result, nil
}

// compare orders documents with the same value by ID, ascending in both directions, so that every document has a fixed
// place.
func (o order) compare(first, second sortedDocument) int {
	comparison := compareValues(first.value, second.value)
	if o.direction == Descending {
		comparison = -comparison
	}
	return cmp.Or(comparison, cmp.Compare(first.document.ID, second.document.ID))
}

// sortedDocument is a document with the field that it is sorted by.
type sortedDocument struct {
	document Document
	field    json.RawMessage
	value    any // *big.Float, string, bool or time.Time
}

// newSortedDocument returns false if the document does not have the field, and an error if it cannot be sorted by it.
func newSortedDocument(document Document, field string) (sortedDocument, bool, error) {
	content, found := fieldOf(document, field)
	if !found {
		return sortedDocument{}, false, nil
	}
	value, valid := sortableValue(content)
	if !valid {
		return sortedDocument{}, false, fmt.Errorf("%w: field %q of document %s/%s has an object or a list, which cannot be sorted",
			ErrInvalidFilter, field, document.Collection, document.ID)
	}
	return sortedDocument{document: document, field: content, value: value}, true, nil
}

// fieldOf finds a field exactly as filter.matches does: it returns false for documents that are not objects, or do not
// have the field, or have null in it.
func fieldOf(document Document, name string) (json.RawMessage, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(document.Data, &fields); err != nil {
		return nil, false
	}
	field, found := fields[name]
	return field, found && string(field) != "null"
}

// sortableValue returns false for objects and lists.
func sortableValue(field json.RawMessage) (any, bool) {
	if text, valid := parseField[string](field); valid {
		return text, true
	}
	if flag, valid := parseField[bool](field); valid {
		return flag, true
	}
	if rounded, valid := roundedNumber(string(field)); valid {
		return exactNumber(string(field), rounded), true
	}
	return nil, false
}

// useTimes replaces the values by times if all of them are times in RFC 3339 format. As text, 10:00:00.5Z would come
// before 10:00:00Z.
func useTimes(entries []sortedDocument) {
	moments := make([]time.Time, 0, len(entries))
	for _, entry := range entries {
		moment, valid := parseField[time.Time](entry.field)
		if !valid {
			return
		}
		moments = append(moments, moment)
	}
	for index, moment := range moments {
		entries[index].value = moment
	}
}

// compareValues returns the order of two values of the same type like cmp.Compare. False comes before true.
func compareValues(first, second any) int {
	switch first := first.(type) {
	case *big.Float:
		return first.Cmp(second.(*big.Float))
	case string:
		return cmp.Compare(first, second.(string))
	case time.Time:
		return first.Compare(second.(time.Time))
	case bool:
		if first == second.(bool) {
			return 0
		} else if first {
			return 1
		}
		return -1
	}
	return 0
}
