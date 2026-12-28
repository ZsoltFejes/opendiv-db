package protocol_test

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
)

type (
	namedText    string
	namedInteger int16
	namedFloat   float32
	namedBool    bool
)

// matchingIDs returns the documents that a query with this value finds with each operator, or that it is refused.
func matchingIDs(collection *opendivdb.Collection, value any) map[opendivdb.Operator]string {
	found := make(map[opendivdb.Operator]string)
	for _, operator := range []opendivdb.Operator{"==", "!=", "<", "<=", ">", ">=", "~"} {
		documents, err := collection.Where("Value", operator, value).Documents()
		if err != nil {
			found[operator] = "refused"
			continue
		}
		for _, document := range documents {
			found[operator] += document.ID + " "
		}
	}
	return found
}

func TestValueComparesLikeBefore(t *testing.T) {
	database, err := opendivdb.Open(opendivdb.Config{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string][]string{
		"Numbers": {
			"-9223372036854775808", "-1.5", "-1", "0", "0.1", "0.10000000149011612", "0.5", "1", "5", "5.0", "1e400", "-1e400",
			"9007199254740992", "9007199254740993", "9007199254740994", "18446744073709551614", "18446744073709551615",
		},
		"Texts": {`""`, `"<b> é"`, `"5"`, `"b"`, `"true"`},
		"Times": {
			`"2026-12-28T10:00:00.123456788Z"`, `"2026-12-28T11:00:00.123456789+01:00"`, `"2026-12-28T10:00:00.12345679Z"`,
			`"0001-01-01T00:00:00Z"`, `"9999-12-31T23:59:59.999999999Z"`,
		},
		"Bools": {"true", "false"},
	}
	for name, values := range fields {
		for index, value := range values {
			if _, err := database.Collection(name).Write(string(rune('a'+index)), map[string]any{"Value": json.RawMessage(value)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, values := range map[string][]any{
		"Numbers": {
			5, int8(-1), int16(5), int32(1), int64(math.MinInt64), int64(9007199254740993), uint(5), uint8(1), uint16(1), uint32(1),
			uint64(math.MaxUint64), uint64(9007199254740993), uintptr(5), namedInteger(5), 5 * time.Nanosecond,
			0.1, float32(0.1), namedFloat(0.1), float64(float32(0.1)), 5.0, -1.5, float64(9007199254740993), math.Copysign(0, -1),
			math.MaxFloat64, math.SmallestNonzeroFloat64, math.Inf(1), math.Inf(-1),
		},
		"Texts": {"", "b", "<b> é", "5", "true", "\u2028", namedText("b"), json.Number("5")},
		"Times": {
			updatedAt, updatedAt.In(time.FixedZone("", 3600)), updatedAt.In(time.FixedZone("", 3601)), time.Time{}, time.Now(),
			time.Date(12026, 1, 1, 0, 0, 0, 1, time.UTC), time.Date(-1, 1, 1, 0, 0, 0, 1, time.UTC),
		},
		"Bools": {true, false, namedBool(true)},
	} {
		collection := database.Collection(name)
		for _, value := range values {
			restored := restore(t, value)
			before, after := matchingIDs(collection, value), matchingIDs(collection, restored)
			for operator, want := range before {
				if after[operator] != want {
					t.Errorf("%T %v became %T %v: %s finds %q, want %q", value, value, restored, restored, operator, after[operator], want)
				}
			}
		}
	}
	// Each kind must still be refused where the original value is.
	for _, value := range []any{5, 0.1, "a", updatedAt, true} {
		for name := range fields {
			collection := database.Collection(name)
			if before, after := matchingIDs(collection, value), matchingIDs(collection, restore(t, value)); before["=="] != after["=="] {
				t.Errorf("%T %v in %s finds %q, want %q", value, value, name, after["=="], before["=="])
			}
		}
	}
}

func restore(t *testing.T, value any) any {
	t.Helper()
	sent, err := protocol.NewValue(value)
	if err != nil {
		t.Fatalf("NewValue(%T %v): %v", value, value, err)
	}
	var received protocol.Value
	sendAndReceive(t, sent, &received)
	restored, err := received.Restore()
	if err != nil {
		t.Fatalf("Restore of %+v: %v", received, err)
	}
	return restored
}

func TestNewValueRefusesOtherTypes(t *testing.T) {
	type namedTime time.Time
	text := "a"
	for _, value := range []any{
		nil, math.NaN(), float32(math.NaN()), []string{"a"}, map[string]int{}, struct{}{}, &text, &updatedAt, namedTime(updatedAt), 1i, "a\xffb",
	} {
		if sent, err := protocol.NewValue(value); !errors.Is(err, opendivdb.ErrInvalidFilter) {
			t.Errorf("NewValue(%T) returned %v, %v, want ErrInvalidFilter", value, sent, err)
		}
	}
}

func TestRestoreRefusesBrokenValues(t *testing.T) {
	texts := map[string][]string{
		"":        {""},
		"other":   {"a"},
		"integer": {"", "a", "1.5", "18446744073709551616", "-9223372036854775809"},
		"float":   {"", "a", "NaN", "1e999"},
		"bool":    {"", "a"},
		"time":    {"", "a", "1", "1.a", "a.000000001", "1.5", "1.-00000001", "1.0000000001", "99999999999999999999.000000000"},
	}
	for kind, broken := range texts {
		for _, text := range slices.Clone(broken) {
			if value, err := (protocol.Value{Type: kind, Text: text}).Restore(); !errors.Is(err, opendivdb.ErrInvalidFilter) {
				t.Errorf("%s %q: Restore returned %v, %v, want ErrInvalidFilter", kind, text, value, err)
			}
		}
	}
}
