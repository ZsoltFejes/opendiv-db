package protocol_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

func documents(ids ...string) []opendivdb.Document {
	result := make([]opendivdb.Document, 0, len(ids))
	for _, id := range ids {
		result = append(result, document(id, `{"Text":"`+id+`"}`))
	}
	return result
}

// randomChange returns a result as it could follow after previous.
func randomChange(random *rand.Rand, previous []opendivdb.Document) []opendivdb.Document {
	current := make([]opendivdb.Document, 0, len(previous))
	for _, before := range previous {
		switch random.IntN(6) {
		case 0: // The document is gone.
		case 1:
			before.UpdatedAt = before.UpdatedAt.Add(time.Nanosecond)
			current = append(current, before)
		case 2:
			before.Data = []byte(fmt.Sprintf(`{"Number":%d}`, random.Uint64()))
			current = slices.Insert(current, random.IntN(len(current)+1), before)
		default:
			current = append(current, before)
		}
	}
	for range random.IntN(4) {
		added := document(fmt.Sprint(random.Uint64()), `"<added>"`)
		current = slices.Insert(current, random.IntN(len(current)+1), added)
	}
	if random.IntN(10) == 0 {
		random.Shuffle(len(current), func(first, second int) { current[first], current[second] = current[second], current[first] })
	}
	return current
}

func TestDifferenceApplied(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	var complete int
	for pair := range 10_000 {
		previous := randomChange(random, documents(strings.Split("abcdefghijkl"[:random.IntN(13)], "")...))
		current := randomChange(random, previous)
		previousCopy := slices.Clone(previous)

		var message protocol.Message
		sendAndReceive(t, protocol.Difference(previous, current), &message)
		applied, err := message.Apply(previous)
		if err != nil || !reflect.DeepEqual(applied, current) {
			t.Fatalf("pair %d: Apply returned %v, %v\nwant %v", pair, applied, err, current)
		}
		if !reflect.DeepEqual(previous, previousCopy) {
			t.Fatalf("pair %d: Apply changed the previous result", pair)
		}
		if message.Complete {
			complete++
		}
	}
	if complete == 0 || complete > 2000 {
		t.Errorf("%d of 10,000 messages were complete results", complete)
	}
}

func TestDifferenceHasOnlyWhatChanged(t *testing.T) {
	previous := documents("a", "b", "c", "d")
	changed := document("d", `"changed"`)
	current := slices.Concat([]opendivdb.Document{changed}, documents("a", "e", "c"))
	want := protocol.Message{
		Removed: []string{"b"},
		Changed: []protocol.Placed{{Position: 0, Document: protocol.DocumentOf(changed)}, placed(2, "e")},
	}
	if got := protocol.Difference(previous, current); !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if got := protocol.Difference(previous, previous); !reflect.DeepEqual(got, protocol.Message{}) {
		t.Errorf("the same result again gives %+v", got)
	}
}

func TestDifferenceNoticesOtherCollection(t *testing.T) {
	previous := documents("a")
	current := documents("a")
	current[0].Collection = "messages"
	applied, err := protocol.Difference(previous, current).Apply(previous)
	if err != nil || !reflect.DeepEqual(applied, current) {
		t.Errorf("Apply returned %v, %v, want %v", applied, err, current)
	}
}

func TestDifferenceFallsBackToComplete(t *testing.T) {
	for name, test := range map[string]struct{ previous, current []opendivdb.Document }{
		"first result":        {nil, documents("a", "b")},
		"empty first result":  {nil, documents()},
		"other order":         {documents("a", "b", "c"), documents("a", "c", "b")},
		"ID twice":            {documents("a"), documents("a", "b", "b")},
		"unchanged ID twice":  {documents("a"), documents("a", "a")},
		"ID twice previously": {documents("a", "a", "b"), documents("a", "b")},
	} {
		message := protocol.Difference(test.previous, test.current)
		if !message.Complete || len(message.Changed) != len(test.current) || message.Removed != nil {
			t.Errorf("%s: got %+v, want the complete result", name, message)
		}
		applied, err := message.Apply(documents("x"))
		if err != nil || !reflect.DeepEqual(applied, test.current) {
			t.Errorf("%s: Apply returned %#v, %v, want %#v", name, applied, err, test.current)
		}
	}
}

func TestEmptyResults(t *testing.T) {
	empty := documents()
	for name, test := range map[string]struct {
		previous, current []opendivdb.Document
		complete          bool
	}{
		"first result":           {nil, empty, true},
		"all documents are gone": {documents("a"), empty, false},
		"still empty":            {empty, empty, false},
		"first document":         {empty, documents("a"), false},
	} {
		var message protocol.Message
		sendAndReceive(t, protocol.Difference(test.previous, test.current), &message)
		if message.Complete != test.complete {
			t.Errorf("%s: Complete is %v", name, message.Complete)
		}
		// DeepEqual tells an empty slice from nil, which would mean that there is no result.
		if applied, err := message.Apply(test.previous); err != nil || !reflect.DeepEqual(applied, test.current) {
			t.Errorf("%s: Apply returned %#v, %v, want %#v", name, applied, err, test.current)
		}
	}
}

func TestApplyRefusesDifferenceToNothing(t *testing.T) {
	for name, message := range map[string]protocol.Message{
		"no change": {},
		"added":     {Changed: []protocol.Placed{placed(0, "a")}},
	} {
		if applied, err := message.Apply(nil); applied != nil || !errors.Is(err, protocol.ErrInvalidMessage) {
			t.Errorf("%s: Apply returned %v, %v, want ErrInvalidMessage", name, applied, err)
		}
	}
}

func TestApplyReturnsProblem(t *testing.T) {
	_, problem := protocol.ProblemOf(opendivdb.ErrInvalidFilter)
	if applied, err := (protocol.Message{Problem: &problem}).Apply(documents("a")); applied != nil || !errors.Is(err, opendivdb.ErrInvalidFilter) {
		t.Errorf("Apply returned %v, %v, want ErrInvalidFilter", applied, err)
	}
}

func placed(position int, id string) protocol.Placed {
	return protocol.Placed{Position: position, Document: protocol.DocumentOf(documents(id)[0])}
}

func TestApplyRefusesWrongPositions(t *testing.T) {
	for name, message := range map[string]protocol.Message{
		"negative":               {Changed: []protocol.Placed{placed(-1, "x")}},
		"behind the end":         {Changed: []protocol.Placed{placed(4, "x")}},
		"huge":                   {Changed: []protocol.Placed{placed(math.MaxInt, "x")}},
		"gap at the end":         {Changed: []protocol.Placed{placed(3, "x"), placed(5, "y")}},
		"same position twice":    {Changed: []protocol.Placed{placed(1, "x"), placed(1, "y")}},
		"wrong order":            {Changed: []protocol.Placed{placed(2, "x"), placed(1, "y")}},
		"gap in complete result": {Complete: true, Changed: []protocol.Placed{placed(1, "x")}},
		"removed is unknown":     {Removed: []string{"x"}},
		"removed twice":          {Removed: []string{"a", "a"}},
		"removed and changed":    {Removed: []string{"a"}, Changed: []protocol.Placed{placed(0, "a")}},
		"changed twice":          {Changed: []protocol.Placed{placed(0, "a"), placed(1, "a")}},
		"removed from complete":  {Complete: true, Removed: []string{"a"}},
	} {
		previous := documents("a", "b", "c")
		if applied, err := message.Apply(previous); applied != nil || !errors.Is(err, protocol.ErrInvalidMessage) {
			t.Errorf("%s: Apply returned %v, %v, want ErrInvalidMessage", name, applied, err)
		}
		if !reflect.DeepEqual(previous, documents("a", "b", "c")) {
			t.Errorf("%s: Apply changed the previous result", name)
		}
	}
}

func FuzzApply(f *testing.F) {
	f.Add(`{"removed":["b"],"changed":[{"position":0,"document":{"ID":"d","Data":1}},{"position":2,"document":{"ID":"e","Data":1}}]}`)
	f.Add(`{"complete":true,"changed":[{"position":0,"document":{"ID":"a","Data":1}}]}`)
	f.Add(`{"changed":[{"position":9223372036854775807}]}`)
	f.Add(`{"error":{"code":"invalid_filter","message":"text"}}`)
	f.Fuzz(func(t *testing.T, line string) {
		var message protocol.Message
		if protocol.Decode(strings.NewReader(line), &message) != nil {
			t.Skip()
		}
		previous := documents("a", "b", "c", "d")
		applied, err := message.Apply(previous)
		if !reflect.DeepEqual(previous, documents("a", "b", "c", "d")) {
			t.Fatal("Apply changed the previous result")
		}
		if err != nil {
			return
		}
		if len(applied) > len(previous)+len(message.Changed) {
			t.Fatalf("the result has %d documents", len(applied))
		}
		for _, changed := range message.Changed {
			if !reflect.DeepEqual(applied[changed.Position], changed.Document.Restore()) {
				t.Fatalf("position %d has %v, want %v", changed.Position, applied[changed.Position], changed.Document)
			}
		}
		for _, removed := range message.Removed {
			if slices.ContainsFunc(applied, func(document opendivdb.Document) bool { return document.ID == removed }) {
				t.Fatalf("%q is still there", removed)
			}
		}
	})
}

func TestSameVersion(t *testing.T) {
	first := opendivdb.Document{Collection: "Fruits", ID: "apple", UpdatedAt: time.Unix(1, 0), Data: json.RawMessage("1")}
	for name, test := range map[string]struct {
		change func(document *opendivdb.Document)
		want   bool
	}{
		"nothing":    {func(*opendivdb.Document) {}, true},
		"time zone":  {func(document *opendivdb.Document) { document.UpdatedAt = document.UpdatedAt.UTC() }, true},
		"collection": {func(document *opendivdb.Document) { document.Collection = "Nuts" }, false},
		"ID":         {func(document *opendivdb.Document) { document.ID = "pear" }, false},
		"time":       {func(document *opendivdb.Document) { document.UpdatedAt = time.Unix(1, 1) }, false},
		"data":       {func(document *opendivdb.Document) { document.Data = json.RawMessage("2") }, false},
	} {
		second := first
		test.change(&second)
		if got := protocol.SameVersion(first, second); got != test.want {
			t.Errorf("%s: SameVersion returned %t", name, got)
		}
	}
}
