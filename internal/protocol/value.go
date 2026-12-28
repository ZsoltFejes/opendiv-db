package protocol

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// The types of a Value. The package compares each of them in another way.
const (
	integerType = "integer"
	floatType   = "float"
	textType    = "text"
	timeType    = "time"
	boolType    = "bool"
)

// Value is the value of a filter together with its type, because JSON cannot tell 5 from 5.0 or a time from a text.
type Value struct {
	Type string `json:"type"`
	// Text is the value as text, because many programs round numbers in JSON.
	Text string `json:"text"`
}

// NewValue returns ErrInvalidFilter for the types that Collection.Where refuses, and for texts that are not valid UTF-8,
// which JSON cannot hold.
func NewValue(value any) (Value, error) {
	if moment, isTime := value.(time.Time); isTime {
		// The texts for times that Go offers end with the year 9999.
		return Value{Type: timeType, Text: fmt.Sprintf("%d.%09d", moment.Unix(), moment.Nanosecond())}, nil
	}
	reflected := reflect.ValueOf(value)
	switch {
	case reflected.CanInt():
		return Value{Type: integerType, Text: strconv.FormatInt(reflected.Int(), 10)}, nil
	case reflected.CanUint():
		return Value{Type: integerType, Text: strconv.FormatUint(reflected.Uint(), 10)}, nil
	case reflected.CanFloat() && !math.IsNaN(reflected.Float()):
		// The shortest text that is exact for the type is also what the package compares a float32 by.
		return Value{Type: floatType, Text: strconv.FormatFloat(reflected.Float(), 'g', -1, reflected.Type().Bits())}, nil
	case reflected.Kind() == reflect.Bool:
		return Value{Type: boolType, Text: strconv.FormatBool(reflected.Bool())}, nil
	case reflected.Kind() == reflect.String && utf8.ValidString(reflected.String()):
		return Value{Type: textType, Text: reflected.String()}, nil
	case reflected.Kind() == reflect.String:
		return Value{}, fmt.Errorf("%w: the value is not valid UTF-8", opendivdb.ErrInvalidFilter)
	case reflected.CanFloat():
		return Value{}, fmt.Errorf("%w: the value is not a number", opendivdb.ErrInvalidFilter)
	}
	return Value{}, fmt.Errorf("%w: a value of type %T", opendivdb.ErrInvalidFilter, value)
}

// Restore returns a value that Collection.Where compares like the one given to NewValue. It returns ErrInvalidFilter if
// there can be no such value.
func (v Value) Restore() (any, error) {
	restored, err := v.parse()
	if err != nil {
		return nil, fmt.Errorf("%w: value %q of type %q: %w", opendivdb.ErrInvalidFilter, v.Text, v.Type, err)
	}
	return restored, nil
}

func (v Value) parse() (any, error) {
	switch v.Type {
	case integerType:
		if integer, err := strconv.ParseInt(v.Text, 10, 64); err == nil {
			return integer, nil
		}
		return strconv.ParseUint(v.Text, 10, 64)
	case floatType:
		float, err := strconv.ParseFloat(v.Text, 64)
		if err == nil && math.IsNaN(float) {
			err = strconv.ErrSyntax
		}
		return float, err
	case textType:
		return v.Text, nil
	case timeType:
		return parseTime(v.Text)
	case boolType:
		return strconv.ParseBool(v.Text)
	}
	return nil, errors.New("the type is unknown")
}

// parseTime reads the seconds since 1970, a dot, and nine digits for the nanoseconds.
func parseTime(text string) (time.Time, error) {
	secondsText, nanosecondsText, _ := strings.Cut(text, ".")
	seconds, err := strconv.ParseInt(secondsText, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	nanoseconds, err := strconv.ParseUint(nanosecondsText, 10, 32)
	if err != nil {
		return time.Time{}, err
	}
	if len(nanosecondsText) != 9 {
		return time.Time{}, strconv.ErrSyntax
	}
	return time.Unix(seconds, int64(nanoseconds)).UTC(), nil
}
