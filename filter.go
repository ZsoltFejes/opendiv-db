package opendivdb

import (
	"cmp"
	"encoding/json"
	"fmt"
	"reflect"
	"time"
)

// Operator says how a field is compared to the value of a filter.
type Operator string

// The operators for Where.
const (
	Equal          Operator = "=="
	NotEqual       Operator = "!="
	Less           Operator = "<"
	LessOrEqual    Operator = "<="
	Greater        Operator = ">"
	GreaterOrEqual Operator = ">="
)

// accepts reports whether a comparison result, as returned by cmp.Compare, satisfies the operator.
func (o Operator) accepts(comparison int) bool {
	switch o {
	case Equal:
		return comparison == 0
	case NotEqual:
		return comparison != 0
	case Less:
		return comparison < 0
	case LessOrEqual:
		return comparison <= 0
	case Greater:
		return comparison > 0
	case GreaterOrEqual:
		return comparison >= 0
	}
	return false
}

// filter matches documents by one field.
type filter struct {
	field    string
	operator Operator
	given    any // the value as the caller passed it
	value    any // number, string, bool or time.Time, or an unsupported type that validate rejects
}

func newFilter(field string, operator Operator, value any) filter {
	return filter{field: field, operator: operator, given: value, value: comparableValue(value)}
}

// comparableValue converts every number type to number, and named strings and bools to string and bool.
func comparableValue(value any) any {
	reflected := reflect.ValueOf(value)
	if number, valid := newNumber(reflected); valid {
		return number
	}
	switch reflected.Kind() {
	case reflect.String:
		return reflected.String()
	case reflect.Bool:
		return reflected.Bool()
	}
	return value
}

func (f filter) validate() error {
	switch f.value.(type) {
	case number, string, time.Time:
		switch f.operator {
		case Equal, NotEqual, Less, LessOrEqual, Greater, GreaterOrEqual:
			return nil
		}
	case bool:
		switch f.operator {
		case Equal, NotEqual:
			return nil
		}
	}
	return fmt.Errorf("%w: %s %s %v with a value of type %T", ErrInvalidFilter, f.field, f.operator, f.given, f.given)
}

// matches returns false for documents that are not objects, or do not have the field, or have null in it.
func (f filter) matches(document Document) (bool, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(document.Data, &fields); err != nil {
		return false, nil
	}
	field, found := fields[f.field]
	if !found || string(field) == "null" {
		return false, nil
	}
	comparison, sameType := compareField(field, f.value)
	if !sameType {
		return false, fmt.Errorf("%w: field %q of document %s/%s cannot be compared to a value of type %T",
			ErrInvalidFilter, f.field, document.Collection, document.ID, f.given)
	}
	return f.operator.accepts(comparison), nil
}

// compareField returns the order of field and value like cmp.Compare, and false if their types do not fit together.
func compareField(field json.RawMessage, value any) (int, bool) {
	switch value := value.(type) {
	case number:
		return compareNumber(string(field), value)
	case string:
		if text, valid := parseField[string](field); valid {
			return cmp.Compare(text, value), true
		}
	case time.Time:
		if moment, valid := parseField[time.Time](field); valid {
			return moment.Compare(value), true
		}
	case bool:
		if flag, valid := parseField[bool](field); valid && flag == value {
			return 0, true
		} else if valid {
			return 1, true
		}
	}
	return 0, false
}

func parseField[Value any](field json.RawMessage) (Value, bool) {
	var value Value
	err := json.Unmarshal(field, &value)
	return value, err == nil
}
