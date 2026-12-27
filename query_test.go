package opendivdb_test

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

func TestWhere(t *testing.T) {
	start := time.Date(2024, 5, 1, 10, 0, 0, 500, time.UTC)
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	write(t, fruits, "1", fruit{Name: "apple", Count: 1, Ripe: true, Picked: start})
	write(t, fruits, "2", fruit{Name: "banana", Count: 2, Ripe: false, Picked: start.Add(time.Hour)})
	write(t, fruits, "3", fruit{Name: "cherry", Count: 3, Ripe: true, Picked: start.Add(2 * time.Hour)})
	write(t, fruits, "null", map[string]any{"Name": nil, "Count": nil})
	write(t, fruits, "other fields", map[string]any{"Weight": 5})
	write(t, fruits, "number", 2)
	write(t, fruits, "text", "banana")
	write(t, fruits, "list", []int{2})
	write(t, fruits, "nothing", nil)

	type named string
	sameTime := start.Add(time.Hour).In(time.FixedZone("elsewhere", 7200))
	for operator, want := range map[opendivdb.Operator][]string{
		"==": {"2"}, "!=": {"1", "3"}, "<": {"1"}, "<=": {"1", "2"}, ">": {"3"}, ">=": {"2", "3"},
	} {
		for _, condition := range []struct {
			field string
			value any
		}{
			{"Count", 2}, {"Count", int8(2)}, {"Count", int64(2)}, {"Count", uint16(2)}, {"Count", float32(2)}, {"Count", 2.0},
			{"Name", "banana"}, {"Name", named("banana")}, {"Picked", sameTime},
		} {
			documents, err := fruits.Where(condition.field, operator, condition.value).Documents()
			if err != nil {
				t.Errorf("%s %s %T: %v", condition.field, operator, condition.value, err)
			}
			if got := ids(documents); !slices.Equal(got, want) {
				t.Errorf("%s %s %T(%v) returned %v, want %v", condition.field, operator, condition.value, condition.value, got, want)
			}
		}
	}
	for operator, want := range map[opendivdb.Operator][]string{opendivdb.Equal: {"1", "3"}, opendivdb.NotEqual: {"2"}} {
		documents, err := fruits.Where("Ripe", operator, true).Documents()
		if err != nil || !slices.Equal(ids(documents), want) {
			t.Errorf("Ripe %s true returned %v, %v, want %v", operator, ids(documents), err, want)
		}
	}
}

func TestWhereWithNumbers(t *testing.T) {
	const large = int64(1) << 53 // From here on, float64 cannot hold every integer.
	numbers := open(t, opendivdb.Config{}).Collection("Numbers")
	write(t, numbers, "large", map[string]any{"Number": large})
	write(t, numbers, "large+1", map[string]any{"Number": large + 1})
	write(t, numbers, "maximum", map[string]any{"Number": uint64(math.MaxUint64)})
	write(t, numbers, "tenth", map[string]any{"Number": float32(0.1)})
	write(t, numbers, "tenth in other digits", map[string]any{"Number": json.RawMessage("10e-2")})
	write(t, numbers, "smallest", map[string]any{"Number": -math.MaxFloat64})
	write(t, numbers, "huge", map[string]any{"Number": json.RawMessage("1e9999999999")})
	write(t, numbers, "tiny", map[string]any{"Number": json.RawMessage("1e-9999999999")})
	for _, test := range []struct {
		operator opendivdb.Operator
		value    any
		want     []string
	}{
		{"==", large, []string{"large"}},
		{"==", large + 1, []string{"large+1"}},
		{"==", float64(large), []string{"large", "large+1"}}, // A float cannot tell them apart.
		{">=", float64(large), []string{"huge", "large", "large+1", "maximum"}},
		{"==", float64(math.MaxUint64), []string{"maximum"}},
		{">", large, []string{"huge", "large+1", "maximum"}},
		{"==", uint64(math.MaxUint64), []string{"maximum"}},
		{"==", uint64(math.MaxUint64 - 1), []string{}},
		{"==", float32(0.1), []string{"tenth", "tenth in other digits"}},
		{"==", 0.1, []string{"tenth", "tenth in other digits"}},
		{"<", 0, []string{"smallest"}},
		{"<=", 0.0, []string{"smallest", "tiny"}},
		{">", math.Inf(-1), []string{"huge", "large", "large+1", "maximum", "smallest", "tenth", "tenth in other digits", "tiny"}},
		{">", math.Inf(1), []string{}},
	} {
		documents, err := numbers.Where("Number", test.operator, test.value).Documents()
		if got := ids(documents); err != nil || !slices.Equal(got, test.want) {
			t.Errorf("Number %s %T(%v) returned %v, %v, want %v", test.operator, test.value, test.value, got, err, test.want)
		}
	}
}

func TestWhereLooksAtOneField(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	huge := json.RawMessage("1" + strings.Repeat("0", 400))
	write(t, fruits, "apple", map[string]any{"Count": 3, "Huge": huge, "Nested": map[string]int{"Count": 5}, "count": 7})
	for _, test := range []struct {
		field string
		value any
		want  []string
	}{{"Count", 3, []string{"apple"}}, {"Huge", 3, []string{}}, {"Nested.Count", 5, []string{}}, {"count", 7, []string{"apple"}}, {"COUNT", 3, []string{}}} {
		documents, err := fruits.Where(test.field, "==", test.value).Documents()
		if got := ids(documents); err != nil || !slices.Equal(got, test.want) {
			t.Errorf("%s == %v returned %v, %v, want %v", test.field, test.value, got, err, test.want)
		}
	}
	if documents, err := fruits.Where("Huge", ">", math.MaxFloat64).Documents(); err != nil || len(documents) != 1 {
		t.Errorf("Huge > MaxFloat64 returned %v, %v, want apple", ids(documents), err)
	}
}

func TestWhereComparesTimesExactly(t *testing.T) {
	moment := time.Date(2024, 5, 1, 10, 0, 0, 500, time.UTC)
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	write(t, fruits, "apple", fruit{Picked: moment})
	for value, want := range map[time.Time]int{moment: 1, moment.Add(time.Nanosecond): 0} {
		if documents, err := fruits.Where("Picked", "==", value).Documents(); err != nil || len(documents) != want {
			t.Errorf("Picked == %v returned %v, %v, want %d documents", value, ids(documents), err, want)
		}
	}
}

func TestFilterErrorsNameFieldAndDocument(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	write(t, fruits, "apple", fruit{Name: "apple"})
	_, operatorErr := fruits.Where("Name", "~", "apple").Documents()
	_, typeErr := fruits.Where("Name", "==", 1).Documents()
	for err, parts := range map[error][]string{operatorErr: {"Name", "~"}, typeErr: {"Name", "Fruits/apple"}} {
		for _, part := range parts {
			if err == nil || !strings.Contains(err.Error(), part) {
				t.Errorf("error %v does not contain %s", err, part)
			}
		}
	}
}

func TestWhereRejectsInvalidFilter(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	check := func(name string, query *opendivdb.Query) {
		t.Helper()
		if _, err := query.Documents(); !errors.Is(err, opendivdb.ErrInvalidFilter) {
			t.Errorf("%s returned %v, want ErrInvalidFilter", name, err)
		}
	}
	check("unknown operator", fruits.Where("Count", "~", 1))
	check("order of bools", fruits.Where("Ripe", "<", true))
	check("list value", fruits.Where("Count", "==", []int{1}))
	check("no value", fruits.Where("Count", "==", nil))
	check("not a number", fruits.Where("Count", ">", math.NaN()))
	write(t, fruits, "apple", fruit{Name: "apple", Count: 1})
	check("number field and string value", fruits.Where("Count", "==", "1"))
	check("string field and number value", fruits.Where("Name", "==", 1))
	check("bool field and number value", fruits.Where("Ripe", "==", 1))
	check("text field and time value", fruits.Where("Name", "<", time.Now()))
}

func TestQueriesAreIndependent(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	write(t, fruits, "1", fruit{Count: 1})
	write(t, fruits, "2", fruit{Count: 2})
	first, second := fruits.Where("Count", "==", 1), fruits.Where("Count", "==", 2)
	for _, expectation := range []struct {
		list func() ([]opendivdb.Document, error)
		want []string
	}{{first.Documents, []string{"1"}}, {second.Documents, []string{"2"}}, {fruits.Documents, []string{"1", "2"}}} {
		documents, err := expectation.list()
		if err != nil || !slices.Equal(ids(documents), expectation.want) {
			t.Errorf("got %v, %v, want %v", ids(documents), err, expectation.want)
		}
	}
}
