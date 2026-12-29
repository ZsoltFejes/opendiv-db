package opendivdb_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// writeValues stores one document for each value, with the value as JSON in the field Value.
func writeValues(t testing.TB, collection *opendivdb.Collection, valueByID map[string]string) {
	t.Helper()
	for id, value := range valueByID {
		write(t, collection, id, map[string]any{"Value": json.RawMessage(value)})
	}
}

func expectIDs(t testing.TB, query *opendivdb.Query, want ...string) []opendivdb.Document {
	t.Helper()
	documents, err := query.Documents()
	if got := ids(documents); err != nil || !slices.Equal(got, want) {
		t.Errorf("Documents returned %v, %v, want %v", got, err, want)
	}
	return documents
}

// expectInvalid checks that the query fails when it runs and, like an invalid filter, already when it is subscribed to.
func expectInvalid(t testing.TB, name string, query *opendivdb.Query) {
	t.Helper()
	if _, err := query.Documents(); !errors.Is(err, opendivdb.ErrInvalidFilter) {
		t.Errorf("%s: Documents returned %v, want ErrInvalidFilter", name, err)
	}
	if _, err := query.Subscribe(); !errors.Is(err, opendivdb.ErrInvalidFilter) {
		t.Errorf("%s: Subscribe returned %v, want ErrInvalidFilter", name, err)
	}
}

func TestOrderByNumbers(t *testing.T) {
	numbers := open(t, opendivdb.Config{}).Collection("Numbers")
	writeValues(t, numbers, map[string]string{
		"a": "9007199254740993", "b": "9007199254740992", "c": "2", "d": "1.5", "e": "1", "f": "-3", "g": "18446744073709551615",
		"h": "9007199254740992.5", "i": "10",
	})
	expectIDs(t, numbers.OrderBy("Value", opendivdb.Ascending), "f", "e", "d", "c", "i", "b", "h", "a", "g")
	expectIDs(t, numbers.OrderBy("Value", opendivdb.Descending), "g", "a", "h", "b", "i", "c", "d", "e", "f")
	expectIDs(t, numbers.Where("Value", ">", 1).OrderBy("Value", opendivdb.Ascending), "d", "c", "i", "b", "h", "a", "g")
}

func TestOrderByNumbersWithHugeExponents(t *testing.T) {
	numbers := open(t, opendivdb.Config{}).Collection("Numbers")
	writeValues(t, numbers, map[string]string{
		"a": "1e999999999", "b": "1e99999999999999999999", "c": "1e400", "d": "1e401", // The first two count as infinite.
		"e": "1", "f": "1e-400", "g": "1e-999999999", "h": "0", "i": "-1e-99999999999999999999", "j": "0e999999999", // The last four count as zero.
		"k": "-1e400", "l": "-1e999999999",
	})
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	ascending := []string{"l", "k", "g", "h", "i", "j", "f", "e", "c", "d", "a", "b"}
	expectIDs(t, numbers.OrderBy("Value", opendivdb.Ascending), ascending...)
	expectIDs(t, numbers.OrderBy("Value", opendivdb.Descending), "a", "b", "d", "c", "e", "f", "g", "h", "i", "j", "k", "l")
	runtime.ReadMemStats(&after)
	// A number written out with all its digits would need hundreds of megabytes.
	if used := after.TotalAlloc - before.TotalAlloc; used > 50<<20 {
		t.Errorf("sorting used %d bytes", used)
	}
	expectPages(t, numbers.OrderBy("Value", opendivdb.Ascending), 1, ascending)
}

func TestOrderByTime(t *testing.T) {
	messages := open(t, opendivdb.Config{}).Collection("Messages")
	writeValues(t, messages, map[string]string{
		"c": `"2024-05-01T10:00:00Z"`, "b": `"2024-05-01T10:00:00.5Z"`, "a": `"2024-05-01T12:00:01+02:00"`,
	})
	expectIDs(t, messages.OrderBy("Value", opendivdb.Ascending), "c", "b", "a")
	expectIDs(t, messages.OrderBy("Value", opendivdb.Descending), "a", "b", "c")
}

func TestOrderByTextWhenOneIsNoTime(t *testing.T) {
	messages := open(t, opendivdb.Config{}).Collection("Messages")
	writeValues(t, messages, map[string]string{
		"a": `"2024-05-01T10:00:00Z"`, "b": `"2024-05-01T10:00:00.5Z"`, "c": `"2024-05-01T12:00:01+02:00"`, "d": `"later"`, "e": `"Later"`,
	})
	expectIDs(t, messages.OrderBy("Value", opendivdb.Ascending), "b", "a", "c", "e", "d")
	expectIDs(t, messages.Where("Value", "<", "L").OrderBy("Value", opendivdb.Ascending), "a", "b", "c")
}

func TestOrderByBool(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	writeValues(t, fruits, map[string]string{"a": "true", "b": "false", "c": "true"})
	expectIDs(t, fruits.OrderBy("Value", opendivdb.Ascending), "b", "a", "c")
	expectIDs(t, fruits.OrderBy("Value", opendivdb.Descending), "a", "c", "b")
}

func TestOrderLeavesOutMissingAndNull(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	writeValues(t, fruits, map[string]string{"a": "2", "b": "1", "null": "null"})
	write(t, fruits, "other field", map[string]any{"Weight": 5})
	write(t, fruits, "number", 2)
	write(t, fruits, "list", []int{2})
	write(t, fruits, "nothing", nil)
	expectIDs(t, fruits.OrderBy("Value", opendivdb.Ascending), "b", "a")
	expectIDs(t, fruits.OrderBy("Missing", opendivdb.Ascending))
}

func TestOrderFindsFieldsLikeWhere(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	for id, data := range map[string]string{
		"exact": `{"Count":1}`, "null": `{"Count":null}`, "missing": `{}`, "letter case": `{"count":1}`, "both cases": `{"Count":1,"count":null}`,
		"twice": `{"Count":null,"Count":1}`, "null last": `{"Count":1,"Count":null}`, "empty": `{"":1}`, "nested": `{"Nested":{"Count":1}}`,
		"text": `"Count"`, "list": `["Count"]`, "escaped": `{"\u0043ount":1}`,
	} {
		write(t, fruits, id, json.RawMessage(data))
	}
	for field, want := range map[string][]string{
		"Count": {"both cases", "escaped", "exact", "twice"}, "count": {"letter case"}, "COUNT": {}, "": {"empty"}, "Nested.Count": {},
	} {
		expectIDs(t, fruits.Where(field, "==", 1), want...)
		expectIDs(t, fruits.OrderBy(field, opendivdb.Ascending), want...)
	}
}

func TestOrderWithEqualValuesIsByID(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	writeValues(t, fruits, map[string]string{"c": "1", "a": "1.0", "b": "10e-1", "d": "0", "e": "2"})
	expectIDs(t, fruits.OrderBy("Value", opendivdb.Ascending), "d", "a", "b", "c", "e")
	expectIDs(t, fruits.OrderBy("Value", opendivdb.Descending), "e", "a", "b", "c", "d")

	messages := open(t, opendivdb.Config{}).Collection("Messages")
	writeValues(t, messages, map[string]string{"b": `"2024-05-01T10:00:00Z"`, "a": `"2024-05-01T12:00:00+02:00"`})
	expectIDs(t, messages.OrderBy("Value", opendivdb.Ascending), "a", "b")
	expectIDs(t, messages.OrderBy("Value", opendivdb.Descending), "a", "b")
}

func TestOrderRefusesMixedTypes(t *testing.T) {
	database := open(t, opendivdb.Config{})
	for name, values := range map[string]map[string]string{
		"number and text": {"a": "1", "b": `"1"`}, "number and bool": {"a": "1", "b": "true"}, "text and bool": {"a": `"true"`, "b": "true"},
		"object": {"b": "{}"}, "list": {"b": "[1]"},
	} {
		collection := database.Collection(name)
		writeValues(t, collection, values)
		query := collection.OrderBy("Value", opendivdb.Ascending).Limit(1)
		_, err := query.Documents()
		if !errors.Is(err, opendivdb.ErrInvalidFilter) || !strings.Contains(err.Error(), name+"/b") || !strings.Contains(err.Error(), "Value") {
			t.Errorf("%s returned %v, want ErrInvalidFilter with field and document", name, err)
		}
		if _, err := subscribe(t, query).Next(t.Context()); !errors.Is(err, opendivdb.ErrInvalidFilter) {
			t.Errorf("%s: Next returned %v, want ErrInvalidFilter", name, err)
		}
	}
}

func TestOrderRefusesUnknownDirection(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	expectInvalid(t, "unknown direction", fruits.OrderBy("Value", "sideways"))
	expectInvalid(t, "no direction", fruits.Where("Value", ">", 1).OrderBy("Value", ""))
}

func TestLimit(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	writeValues(t, fruits, map[string]string{"a": "3", "b": "1", "c": "2"})
	for _, count := range []int{0, -1, math.MinInt} {
		expectInvalid(t, fmt.Sprintf("limit of %d", count), fruits.Limit(count))
	}
	expectIDs(t, fruits.Limit(2), "a", "b")
	expectIDs(t, fruits.Limit(3), "a", "b", "c")
	expectIDs(t, fruits.Limit(math.MaxInt), "a", "b", "c")
	expectIDs(t, fruits.Where("Value", "<", 3).Limit(1), "b")
	expectIDs(t, fruits.OrderBy("Value", opendivdb.Ascending).Limit(2), "b", "c")
	expectIDs(t, fruits.Limit(2).OrderBy("Value", opendivdb.Ascending), "b", "c")
}

func TestQueryIsNotChangedByItsMethods(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	writeValues(t, fruits, map[string]string{"a": "3", "b": "1", "c": "2"})
	filtered := fruits.Where("Value", ">", 1)
	ascending := filtered.OrderBy("Value", opendivdb.Ascending)
	descending := ascending.OrderBy("Value", opendivdb.Descending)
	limited := ascending.Limit(1)
	unlimited := limited.Limit(5)
	first := expectIDs(t, limited, "c")[0]
	next := limited.After(first)
	expectIDs(t, next, "a")
	first.Data[len(`{"Value":`)] = '9' // The query keeps the value that the document had when After was called.
	expectIDs(t, next, "a")

	expectIDs(t, filtered, "a", "c")
	expectIDs(t, ascending, "c", "a")
	expectIDs(t, descending, "a", "c")
	expectIDs(t, limited, "c")
	expectIDs(t, unlimited, "c", "a")
}

// expectPages goes through the results of query page by page.
func expectPages(t *testing.T, query *opendivdb.Query, size int, want []string) {
	t.Helper()
	var got []string
	page := query.Limit(size)
	for range len(want) + 1 {
		documents, err := page.Documents()
		if err != nil {
			t.Fatal(err)
		}
		if len(documents) == 0 {
			break
		}
		if remaining := len(want) - len(got); len(documents) != min(size, remaining) {
			t.Fatalf("page has %d documents, want %d", len(documents), min(size, remaining))
		}
		got = append(got, ids(documents)...)
		page = page.After(documents[len(documents)-1])
	}
	if !slices.Equal(got, want) {
		t.Errorf("all pages have %v, want %v", got, want)
	}
}

func TestAfterReturnsEachDocumentOnce(t *testing.T) {
	messages := open(t, opendivdb.Config{}).Collection("Messages")
	var want []string
	for number := range 120 {
		id := fmt.Sprintf("%03d", number)
		want = append(want, id)
		writeValues(t, messages, map[string]string{id: `"2024-05-01T10:00:00Z"`})
	}
	for _, direction := range []opendivdb.Direction{opendivdb.Ascending, opendivdb.Descending} {
		expectPages(t, messages.OrderBy("Value", direction), 50, want)
	}
}

func TestAfterDocumentThatIsGone(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	writeValues(t, fruits, map[string]string{"a": "1", "b": "2", "c": "2", "d": "3"})
	ascending := fruits.OrderBy("Value", opendivdb.Ascending)
	descending := fruits.OrderBy("Value", opendivdb.Descending)
	last := expectIDs(t, ascending.Limit(2), "a", "b")[1]
	writeValues(t, fruits, map[string]string{"b": "9"})
	expectIDs(t, ascending.After(last), "c", "d", "b")
	if err := fruits.Delete("b"); err != nil {
		t.Fatal(err)
	}
	expectIDs(t, ascending.After(last), "c", "d")
	expectIDs(t, descending.After(last), "c", "a")
}

func TestAfterNeedsOrderAndField(t *testing.T) {
	fruits := open(t, opendivdb.Config{}).Collection("Fruits")
	document := write(t, fruits, "a", map[string]any{"Value": 1, "Null": nil, "List": []int{1}})
	expectInvalid(t, "no order", fruits.Limit(1).After(document))
	for _, field := range []string{"Missing", "Null", "List"} {
		expectInvalid(t, field, fruits.OrderBy(field, opendivdb.Ascending).After(document))
	}
	expectInvalid(t, "empty document", fruits.OrderBy("Value", opendivdb.Ascending).After(opendivdb.Document{}))
	expectIDs(t, fruits.Where("Value", ">", 0).After(document).OrderBy("Value", opendivdb.Ascending))
}

func TestAfterNeedsTypeOfResults(t *testing.T) {
	database := open(t, opendivdb.Config{})
	fruits := database.Collection("Fruits")
	writeValues(t, fruits, map[string]string{"a": "1"})
	text := write(t, database.Collection("Texts"), "b", map[string]any{"Value": "1"})
	_, err := fruits.OrderBy("Value", opendivdb.Ascending).After(text).Documents()
	if !errors.Is(err, opendivdb.ErrInvalidFilter) {
		t.Errorf("text after number returned %v, want ErrInvalidFilter", err)
	}
}

func TestAfterDecidesWhetherTextsAreTimes(t *testing.T) {
	messages := open(t, opendivdb.Config{}).Collection("Messages")
	writeValues(t, messages, map[string]string{"a": `"2024-05-01T10:00:00Z"`, "b": `"2024-05-01T10:00:00.5Z"`, "c": `"2024"`})
	ascending := messages.OrderBy("Value", opendivdb.Ascending)
	text := expectIDs(t, ascending.Limit(1), "c")[0]
	if err := messages.Delete("c"); err != nil {
		t.Fatal(err)
	}
	expectIDs(t, ascending.After(text), "b", "a")
	expectIDs(t, ascending, "a", "b")
}

func TestSubscriptionReturnsNewOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		messages := open(t, opendivdb.Config{}).Collection("Messages")
		writeValues(t, messages, map[string]string{
			"a": `"2024-05-01T10:00:00Z"`, "b": `"2024-05-01T10:00:00.5Z"`, "c": `"2024-05-01T10:00:01Z"`,
		})
		subscription := subscribe(t, messages.OrderBy("Value", opendivdb.Ascending).Limit(2))
		expectResult(t, subscription, "a", "b")
		// Now one text is not a time, so all are compared as text.
		writeValues(t, messages, map[string]string{"c": `"later"`})
		expectResult(t, subscription, "b", "a")
	})
}

func TestSubscribeToLatest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		messages := open(t, opendivdb.Config{}).Collection("Messages")
		writeValues(t, messages, map[string]string{"a": `"2024-05-01T10:00:00Z"`, "b": `"2024-05-01T10:00:01Z"`})
		subscription := subscribe(t, messages.OrderBy("Value", opendivdb.Descending).Limit(2))
		expectResult(t, subscription, "b", "a")
		writeValues(t, messages, map[string]string{"c": `"2024-05-01T10:00:02Z"`})
		expectResult(t, subscription, "c", "b")
		writeValues(t, messages, map[string]string{"a": `"2024-05-01T09:00:00Z"`})
		expectNoResult(t, subscription)
	})
}
