package opendivdb_test

import (
	"errors"
	"slices"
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
