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
	value    any // float64, string, bool or time.Time, or an unsupported type that validate rejects
}

func newFilter(field string, operator Operator, value any) filter {
	return filter{field: field, operator: operator, value: comparableValue(value)}
}

// comparableValue converts numbers to float64, which is what a JSON number is decoded to.
func comparableValue(value any) any {
	switch reflected := reflect.ValueOf(value); {
	case !reflected.IsValid():
		return value
	case reflected.CanInt():
		return float64(reflected.Int())
	case reflected.CanUint():
		return float64(reflected.Uint())
	case reflected.CanFloat():
		return reflected.Float()
	case reflected.Kind() == reflect.String:
		return reflected.String()
	case reflected.Kind() == reflect.Bool:
		return reflected.Bool()
	}
	return value
}

func (f filter) validate() error {
	switch f.value.(type) {
	case float64, string, time.Time:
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
	return fmt.Errorf("%w: operator %q with a value of type %T", ErrInvalidFilter, f.operator, f.value)
}

// matches returns false for documents that are not objects or do not have the field.
func (f filter) matches(document Document) (bool, error) {
	var fields map[string]any
	if err := json.Unmarshal(document.Data, &fields); err != nil {
		return false, nil
	}
	field := fields[f.field]
	if field == nil {
		return false, nil
	}
	comparison, comparable := compareField(field, f.value)
	if !comparable {
		return false, fmt.Errorf("%w: field %q of document %s/%s cannot be compared to a value of type %T",
			ErrInvalidFilter, f.field, document.Collection, document.ID, f.value)
	}
	return f.operator.accepts(comparison), nil
}

// compareField returns the order of field and value like cmp.Compare, and false if their types do not fit together.
func compareField(field, value any) (int, bool) {
	switch value := value.(type) {
	case float64:
		number, matches := field.(float64)
		return cmp.Compare(number, value), matches
	case string:
		text, matches := field.(string)
		return cmp.Compare(text, value), matches
	case time.Time:
		text, _ := field.(string)
		moment, err := time.Parse(time.RFC3339Nano, text)
		return moment.Compare(value), err == nil
	case bool:
		flag, matches := field.(bool)
		if flag == value {
			return 0, matches
		}
		return 1, matches
	}
	return 0, false
}
