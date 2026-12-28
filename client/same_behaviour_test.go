package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/google/uuid"
)

// These interfaces have what the package and the SDK have in common, without the contexts.
type (
	anyDatabase interface {
		Collection(name string) anyCollection
		Collections() ([]opendivdb.CollectionState, error)
	}
	anyCollection interface {
		Add(value any) (opendivdb.Document, error)
		Write(id string, value any) (opendivdb.Document, error)
		WriteIfUnchanged(id string, previous opendivdb.Document, value any) (opendivdb.Document, error)
		Document(id string) (opendivdb.Document, error)
		Documents() ([]opendivdb.Document, error)
		Delete(id string) error
		Where(field string, operator opendivdb.Operator, value any) anyQuery
		OrderBy(field string, direction opendivdb.Direction) anyQuery
		Limit(count int) anyQuery
	}
	anyQuery interface {
		OrderBy(field string, direction opendivdb.Direction) anyQuery
		Limit(count int) anyQuery
		After(document opendivdb.Document) anyQuery
		Documents() ([]opendivdb.Document, error)
	}
)

// The package.
type (
	embeddedDatabase   struct{ *opendivdb.Database }
	embeddedCollection struct{ *opendivdb.Collection }
	embeddedQuery      struct{ *opendivdb.Query }
)

func (d embeddedDatabase) Collection(name string) anyCollection {
	return embeddedCollection{d.Database.Collection(name)}
}
func (c embeddedCollection) Where(field string, operator opendivdb.Operator, value any) anyQuery {
	return embeddedQuery{c.Collection.Where(field, operator, value)}
}
func (c embeddedCollection) OrderBy(field string, direction opendivdb.Direction) anyQuery {
	return embeddedQuery{c.Collection.OrderBy(field, direction)}
}
func (c embeddedCollection) Limit(count int) anyQuery {
	return embeddedQuery{c.Collection.Limit(count)}
}
func (q embeddedQuery) OrderBy(field string, direction opendivdb.Direction) anyQuery {
	return embeddedQuery{q.Query.OrderBy(field, direction)}
}
func (q embeddedQuery) Limit(count int) anyQuery {
	return embeddedQuery{q.Query.Limit(count)}
}
func (q embeddedQuery) After(document opendivdb.Document) anyQuery {
	return embeddedQuery{q.Query.After(document)}
}

// The SDK.
type (
	remoteDatabase struct {
		*Database
		ctx context.Context
	}
	remoteCollection struct {
		*Collection
		ctx context.Context
	}
	remoteQuery struct {
		*Query
		ctx context.Context
	}
)

func (d remoteDatabase) Collection(name string) anyCollection {
	return remoteCollection{d.Database.Collection(name), d.ctx}
}
func (d remoteDatabase) Collections() ([]opendivdb.CollectionState, error) {
	return d.Database.Collections(d.ctx)
}
func (c remoteCollection) Add(value any) (opendivdb.Document, error) {
	return c.Collection.Add(c.ctx, value)
}
func (c remoteCollection) Write(id string, value any) (opendivdb.Document, error) {
	return c.Collection.Write(c.ctx, id, value)
}
func (c remoteCollection) WriteIfUnchanged(id string, previous opendivdb.Document, value any) (opendivdb.Document, error) {
	return c.Collection.WriteIfUnchanged(c.ctx, id, previous, value)
}
func (c remoteCollection) Document(id string) (opendivdb.Document, error) {
	return c.Collection.Document(c.ctx, id)
}
func (c remoteCollection) Documents() ([]opendivdb.Document, error) {
	return c.Collection.Documents(c.ctx)
}
func (c remoteCollection) Delete(id string) error {
	return c.Collection.Delete(c.ctx, id)
}
func (c remoteCollection) Where(field string, operator opendivdb.Operator, value any) anyQuery {
	return remoteQuery{c.Collection.Where(field, operator, value), c.ctx}
}
func (c remoteCollection) OrderBy(field string, direction opendivdb.Direction) anyQuery {
	return remoteQuery{c.Collection.OrderBy(field, direction), c.ctx}
}
func (c remoteCollection) Limit(count int) anyQuery {
	return remoteQuery{c.Collection.Limit(count), c.ctx}
}
func (q remoteQuery) OrderBy(field string, direction opendivdb.Direction) anyQuery {
	return remoteQuery{q.Query.OrderBy(field, direction), q.ctx}
}
func (q remoteQuery) Limit(count int) anyQuery {
	return remoteQuery{q.Query.Limit(count), q.ctx}
}
func (q remoteQuery) After(document opendivdb.Document) anyQuery {
	return remoteQuery{q.Query.After(document), q.ctx}
}
func (q remoteQuery) Documents() ([]opendivdb.Document, error) {
	return q.Query.Documents(q.ctx)
}

// place is a database that a case works with, and its folder on the disk. It notes what the methods return.
type place struct {
	anyDatabase
	folder string
	t      *testing.T
	notes  []note
}

type note struct {
	step      string
	documents []opendivdb.Document
	err       error
}

// comparedErrors are the errors that both ways have to return in the same situations.
var comparedErrors = map[string]error{
	"not found":      opendivdb.ErrNotFound,
	"changed":        opendivdb.ErrChanged,
	"invalid name":   opendivdb.ErrInvalidName,
	"unreadable":     opendivdb.ErrUnreadable,
	"invalid filter": opendivdb.ErrInvalidFilter,
	"replica":        opendivdb.ErrReplica,
	"read-only":      opendivdb.ErrReadOnly,
	"unavailable":    opendivdb.ErrUnavailable,
}

// String returns the IDs and the data of the documents, or the error.
func (n note) String() string {
	if n.err != nil {
		var kinds []string
		for kind, err := range comparedErrors {
			if errors.Is(n.err, err) {
				kinds = append(kinds, kind)
			}
		}
		slices.Sort(kinds)
		return strings.Join(append([]string{"error"}, kinds...), " ")
	}
	texts := make([]string, 0, len(n.documents))
	for _, document := range n.documents {
		texts = append(texts, document.ID+"="+string(document.Data))
	}
	return strings.Join(texts, " ")
}

func (p *place) noteList(step string, documents []opendivdb.Document, err error) {
	p.notes = append(p.notes, note{step: step, documents: documents, err: err})
}

func (p *place) note(step string, document opendivdb.Document, err error) {
	p.noteList(step, []opendivdb.Document{document}, err)
}

func (p *place) noteError(step string, err error) {
	p.noteList(step, nil, err)
}

func (p *place) write(collection, id string, value any) opendivdb.Document {
	p.t.Helper()
	document, err := p.Collection(collection).Write(id, value)
	if err != nil {
		p.t.Fatalf("writing %s/%s: %v", collection, id, err)
	}
	return document
}

// writeJSON writes values under the IDs a, b, c, and so on.
func (p *place) writeJSON(collection string, values ...string) (documents []opendivdb.Document) {
	p.t.Helper()
	for index, value := range values {
		documents = append(documents, p.write(collection, string(rune('a'+index)), json.RawMessage(value)))
	}
	return documents
}

func (p *place) damage(collection, id string) {
	p.t.Helper()
	if err := os.WriteFile(filepath.Join(p.folder, collection, id), []byte("damaged"), 0o600); err != nil {
		p.t.Fatal(err)
	}
}

// sameBehaviour has what is done with both. Each case starts with an empty database.
var sameBehaviour = []struct {
	name string
	run  func(p *place)
	// want has one line for each note. If it is empty, only the two ways are compared.
	want string
	// replica says that the database is one that cannot be changed.
	replica bool
}{
	{name: "add", run: func(p *place) {
		added, err := p.Collection("Fruits").Add(map[string]int{"N": 1})
		read, readErr := p.Collection("Fruits").Document(added.ID)
		if uuid.Validate(added.ID) != nil || read.ID != added.ID {
			p.t.Errorf("the ID is %q, and then %q", added.ID, read.ID)
		}
		added.ID, read.ID = "random", "random"
		p.note("add", added, err)
		p.note("read", read, readErr)
	}, want: `random={"N":1}
		random={"N":1}`},
	{name: "write, read and delete", run: func(p *place) {
		fruits := p.Collection("Fruits")
		for _, value := range []int{1, 2} {
			written, err := fruits.Write("apple", value)
			p.note("write", written, err)
			read, err := fruits.Document("apple")
			p.note("read", read, err)
		}
		for range 2 {
			p.noteError("delete", fruits.Delete("apple"))
			_, err := fruits.Document("apple")
			p.noteError("read after deleting", err)
		}
		documents, err := fruits.Documents()
		p.noteList("documents", documents, err)
	}, want: `apple=1
		apple=1
		apple=2
		apple=2

		error not found

		error not found
		`},
	{name: "nothing there", run: func(p *place) {
		_, err := p.Collection("Missing").Document("apple")
		p.noteError("document", err)
		p.noteError("delete", p.Collection("Missing").Delete("apple"))
		documents, err := p.Collection("Missing").Documents()
		p.noteList("documents", documents, err)
		documents, err = p.Collection("Missing").Where("N", opendivdb.Equal, 1).Documents()
		p.noteList("query", documents, err)
	}, want: `error not found


		`},
	{name: "values", run: func(p *place) {
		for index, value := range storedValues {
			id := fmt.Sprint(index)
			written, err := p.Collection("Values").Write(id, value)
			p.note("write "+id, written, err)
			read, err := p.Collection("Values").Document(id)
			p.note("read "+id, read, err)
		}
		documents, err := p.Collection("Values").Documents()
		p.noteList("documents", documents, err)
	}},
	{name: "large integers and the order of fields", run: func(p *place) {
		p.write("Numbers", "a", json.RawMessage(` { "z" : 12345678901234567890123 , "a" : 1.50 } `))
		read, err := p.Collection("Numbers").Document("a")
		p.note("read", read, err)
	}, want: `a={"z":12345678901234567890123,"a":1.50}`},
	{name: "values that cannot be JSON", run: func(p *place) {
		for step, value := range []any{make(chan int), math.NaN(), json.RawMessage("{"), func() {}} {
			_, writeErr := p.Collection("Fruits").Write("apple", value)
			_, changeErr := p.Collection("Fruits").WriteIfUnchanged("apple", opendivdb.Document{}, value)
			_, addErr := p.Collection("Fruits").Add(value)
			p.noteError(fmt.Sprintf("write %d: %v", step, writeErr), writeErr) // Both have the same text.
			p.noteError(fmt.Sprintf("write if unchanged %d: %v", step, changeErr), changeErr)
			p.noteError(fmt.Sprintf("add %d", step), addErr)
		}
		_, err := p.Collection("Fruits").Document("apple")
		p.noteError("read", err)
	}},
	{name: "write if unchanged", run: func(p *place) {
		fruits := p.Collection("Fruits")
		attempt := func(step, id string, previous opendivdb.Document, value int) opendivdb.Document {
			document, err := fruits.WriteIfUnchanged(id, previous, value)
			p.note(step, document, err)
			return document
		}
		nothing := opendivdb.Document{}
		first := attempt("not there", "apple", nothing, 1)
		attempt("there already", "apple", nothing, 2)
		second := attempt("unchanged", "apple", first, 3)
		attempt("outdated", "apple", first, 4)
		other := second
		other.ID = "pear"
		attempt("version of another ID", "apple", other, 5)
		attempt("version of another document", "pear", second, 6)
		other = second
		other.Collection = "Vegetables"
		attempt("version of another collection", "apple", other, 7)
		other = second
		other.Data = json.RawMessage("30")
		attempt("other data", "apple", other, 8)
		other = second
		other.UpdatedAt = second.UpdatedAt.Add(1)
		attempt("other time", "apple", other, 9)
		other.UpdatedAt = second.UpdatedAt.In(time.FixedZone("", 3600))
		attempt("other time zone", "apple", other, 10)
		attempt("only an ID", "pear", opendivdb.Document{ID: "pear"}, 11)
		attempt("only a collection", "pear", opendivdb.Document{Collection: "Fruits"}, 11)
		attempt("only data", "pear", opendivdb.Document{Data: json.RawMessage("1")}, 11)
		attempt("only a time", "pear", opendivdb.Document{UpdatedAt: time.Unix(0, 0)}, 11)
		pear := attempt("empty in another way", "pear", opendivdb.Document{Data: json.RawMessage{}, UpdatedAt: time.Time{}.In(time.FixedZone("", 3600))}, 12)
		p.noteError("delete", fruits.Delete("pear"))
		attempt("deleted since", "pear", pear, 13)
		attempt("deleted and new", "pear", nothing, 14)
	}, want: `apple=1
		error changed
		apple=3
		error changed
		error changed
		error changed
		error changed
		error changed
		error changed
		apple=10
		error changed
		error changed
		error changed
		error changed
		pear=12

		error changed
		pear=14`},
	{name: "names in all methods", run: func(p *place) {
		for _, name := range unusualNames {
			fruits := p.Collection(name)
			written, err := fruits.Write(name, 1)
			p.note("write "+name, written, err)
			changed, err := fruits.WriteIfUnchanged(name, written, 2)
			p.note("write if unchanged "+name, changed, err)
			read, err := fruits.Document(name)
			p.note("read "+name, read, err)
			documents, err := fruits.Documents()
			p.noteList("documents "+name, documents, err)
			// The files show that both use the same names on the disk.
			folder, err := os.ReadDir(filepath.Join(p.folder, name))
			for _, file := range folder {
				if !file.IsDir() {
					p.noteError("file "+file.Name(), err)
				}
			}
			p.noteError("delete "+name, fruits.Delete(name))
			_, err = fruits.Document(name)
			p.noteError("read again "+name, err)
		}
		p.noteCollections()
	}},
	{name: "names that are not possible", run: func(p *place) {
		for _, name := range []string{"", ".", "..", "a/b", "/", `a\b`, "a\x00b", ".opendivdb", ".OpenDivDB", strings.Repeat("x", 300), strings.Repeat("x", 5000)} {
			_, err := p.Collection("Fruits").Write(name, 1)
			p.noteError("write "+name, err)
			_, err = p.Collection("Fruits").WriteIfUnchanged(name, opendivdb.Document{}, 1)
			p.noteError("write if unchanged "+name, err)
			_, err = p.Collection("Fruits").Document(name)
			p.noteError("read "+name, err)
			p.noteError("delete "+name, p.Collection("Fruits").Delete(name))
		}
		for _, name := range []string{"", ".", "..", "a/b", `a\b`, "a\x00b", ".opendivdb-identity", ".opendivdb-", "lost+found", strings.Repeat("x", 300), strings.Repeat("x", 5000)} {
			_, err := p.Collection(name).Add(1)
			p.noteError("add to "+name, err)
			_, err = p.Collection(name).Document("apple")
			p.noteError("read from "+name, err)
			documents, err := p.Collection(name).Documents()
			p.noteList("documents of "+name, documents, err)
			documents, err = p.Collection(name).Limit(1).Documents()
			p.noteList("query of "+name, documents, err)
		}
	}, want: strings.Repeat("error invalid name\n", 11*4+11*4)},
	{name: "similar names", run: func(p *place) {
		for _, names := range [][2]string{{"Anna", "anna"}, {"\u00e9", "e\u0301"}} {
			names1 := p.Collection("Names")
			p.write("Names", names[0], 1)
			second, err := names1.Document(names[1])
			p.note("read", second, err)
			second, err = names1.WriteIfUnchanged(names[1], opendivdb.Document{}, 2)
			p.note("write if unchanged", second, err)
			second, err = names1.Write(names[1], 3)
			p.note("write", second, err)
			documents, err := names1.Documents()
			p.noteList("documents", documents, err)
		}
	}},
	{name: "collections", run: func(p *place) {
		p.noteCollections()
		p.write("Fruits", "apple", 1)
		p.write("Größen", "a", 1)
		if err := os.Symlink(filepath.Join(p.folder, "nowhere"), filepath.Join(p.folder, "Lost")); err != nil {
			p.t.Fatal(err)
		}
		p.noteCollections()
	}, want: `

		Fruits=
		Größen=
		Lost=
		error unavailable`},
	{name: "damaged document", run: func(p *place) {
		p.write("Fruits", "apple", 1)
		p.damage("Fruits", "pear")
		fruits := p.Collection("Fruits")
		_, err := fruits.Document("pear")
		p.noteError("read", err)
		_, err = fruits.Documents()
		p.noteError("documents", err)
		_, err = fruits.Limit(1).Documents()
		p.noteError("query", err)
		_, err = fruits.WriteIfUnchanged("pear", opendivdb.Document{}, 1)
		p.noteError("write if new", err)
		_, err = fruits.WriteIfUnchanged("pear", opendivdb.Document{ID: "pear"}, 1)
		p.noteError("write if unchanged", err)
		written, err := fruits.Write("pear", 2)
		p.note("write", written, err)
	}, want: `error unreadable
		error unreadable
		error unreadable
		error unreadable
		error unreadable
		pear=2`},
	{name: "read-only", replica: true, run: func(p *place) {
		fruits := p.Collection("Fruits")
		_, err := fruits.Add(1)
		p.noteError("add", err)
		_, err = fruits.Write("apple", 1)
		p.noteError("write", err)
		_, err = fruits.WriteIfUnchanged("apple", opendivdb.Document{}, 1)
		p.noteError("write if new", err)
		_, err = fruits.WriteIfUnchanged("apple", opendivdb.Document{ID: "apple"}, 1)
		p.noteError("write if unchanged", err)
		p.noteError("delete", fruits.Delete("apple"))
		if err := os.Mkdir(filepath.Join(p.folder, "Vegetables"), 0o700); err != nil {
			p.t.Fatal(err)
		}
		p.damage("Vegetables", "carrot")
		_, err = p.Collection("Vegetables").WriteIfUnchanged("carrot", opendivdb.Document{ID: "carrot"}, 1)
		p.noteError("write damaged document if unchanged", err)
		documents, err := fruits.Documents()
		p.noteList("documents", documents, err)
	}, want: `error read-only
		error read-only
		error read-only
		error read-only
		error read-only
		error read-only
		`},
	{name: "folder that became a replica", run: func(p *place) {
		if _, err := opendivdb.OpenReplica(opendivdb.Config{Path: p.folder}); err != nil {
			p.t.Fatal(err)
		}
		_, err := p.Collection("Fruits").Write("apple", 1)
		p.noteError("write", err)
		p.noteError("delete", p.Collection("Fruits").Delete("apple"))
	}, want: `error replica
		error replica`},
	{name: "order of filter, sorting, start and limit", run: func(p *place) {
		documents := p.writeJSON("Numbers", `{"N":5}`, `{"N":3}`, `{"N":4}`, `{"N":1}`, `{"N":3}`, `{"M":3}`)
		found, err := p.Collection("Numbers").Where("N", opendivdb.Greater, 1).OrderBy("N", opendivdb.Descending).After(documents[2]).Limit(2).Documents()
		p.noteList("query", found, err)
	}, want: `b={"N":3} e={"N":3}`},
	{name: "every operator with every value", run: func(p *place) {
		p.writeFields()
		for _, collection := range fieldCollections() {
			for _, operator := range []opendivdb.Operator{"==", "!=", "<", "<=", ">", ">=", "", "=", "~"} {
				for _, value := range filterValues {
					documents, err := p.Collection(collection).Where("F", operator, value).Documents()
					p.noteList(fmt.Sprintf("%s: F %s %v (%T)", collection, operator, value, value), documents, err)
				}
			}
		}
	}},
	{name: "names of fields", run: func(p *place) {
		p.writeJSON("Fields", `{"":1,"a b":2,"🍎":3,"\"":4,"F":5,"f":6,"<":7}`)
		for _, field := range []string{"", "a b", "🍎", `"`, "F", "f", "<", "missing", "a"} {
			documents, err := p.Collection("Fields").Where(field, opendivdb.Greater, 0).Documents()
			p.noteList("where "+field, documents, err)
			documents, err = p.Collection("Fields").OrderBy(field, opendivdb.Ascending).Documents()
			p.noteList("order by "+field, documents, err)
		}
	}},
	{name: "every order with every start and limit", run: func(p *place) {
		p.writeFields()
		for _, collection := range fieldCollections() {
			starts := []opendivdb.Document{{}, {ID: "b"}, {ID: "b", Data: json.RawMessage(`{"F":2}`)}, {ID: "b", Data: json.RawMessage(`{"F":`)}}
			all, err := p.Collection(collection).Documents()
			if err != nil {
				p.t.Fatal(err)
			}
			for _, direction := range []opendivdb.Direction{opendivdb.Ascending, opendivdb.Descending, "", "up"} {
				ordered := p.Collection(collection).OrderBy("F", direction)
				step := fmt.Sprintf("%s, %s", collection, direction)
				documents, err := ordered.Documents()
				p.noteList(step, documents, err)
				for _, limit := range []int{-1, 0, 1, 2, 100, math.MaxInt} {
					documents, err := ordered.Limit(limit).Documents()
					p.noteList(fmt.Sprintf("%s, limit %d", step, limit), documents, err)
				}
				for _, start := range slices.Concat(starts, all) {
					documents, err := ordered.After(start).Documents()
					p.noteList(fmt.Sprintf("%s, after %s", step, start.ID), documents, err)
				}
			}
			for _, limit := range []int{-1, 0, 1, 2, 100} {
				documents, err := p.Collection(collection).Limit(limit).Documents()
				p.noteList(fmt.Sprintf("%s, limit %d", collection, limit), documents, err)
				documents, err = p.Collection(collection).Limit(limit).After(all[0]).Documents()
				p.noteList(fmt.Sprintf("%s, limit %d with a start but no order", collection, limit), documents, err)
			}
		}
	}},
	{name: "page by page", run: func(p *place) {
		p.writeJSON("Messages", `{"T":"2024-05-01T10:00:00Z"}`, `{"T":"2024-05-01T10:00:00Z"}`, `{"T":"2024-05-01T10:00:00.5Z"}`,
			`{"T":"2024-05-01T12:00:00+02:00"}`, `{"T":"2024-05-01T10:00:00Z"}`)
		pages := p.Collection("Messages").OrderBy("T", opendivdb.Descending).Limit(2)
		page := pages
		for range 4 {
			documents, err := page.Documents()
			for index := range documents {
				documents[index].Data = nil
			}
			p.noteList("page", documents, err)
			if len(documents) == 0 {
				break
			}
			last, err := p.Collection("Messages").Document(documents[len(documents)-1].ID)
			if err != nil {
				p.t.Fatal(err)
			}
			page = pages.After(last)
		}
	}, want: `c= a=
		b= d=
		e=
		`},
	{name: "results are never nil", run: func(p *place) {
		p.writeJSON("Numbers", `{"F":1}`)
		for _, query := range []anyQuery{p.Collection("Numbers").Where("F", opendivdb.Greater, 1), p.Collection("Missing").Limit(1), p.Collection("Numbers").OrderBy("G", opendivdb.Ascending)} {
			documents, err := query.Documents()
			if documents == nil {
				p.t.Error("the result is nil")
			}
			p.noteList("query", documents, err)
		}
	}},
}

func (p *place) noteCollections() {
	p.t.Helper()
	states, err := p.Collections()
	p.noteError("collections", err)
	for _, state := range states {
		p.note("name", opendivdb.Document{ID: state.Name}, nil)
		if state.Err != nil {
			p.noteError("state of "+state.Name, state.Err)
		}
	}
}

// unusualNames have a meaning in URLs, or look like something else there.
var unusualNames = []string{
	"a b", " a ", "a?b", "a&b=c", "a&collection=c", "a#b", "a%2Fb", "%2F", "%", "%zz", "a+b", "a;b", "a=b", "a:b", "~a", "a\"b", "a\tb", "a\nb",
	"🍎", "👩‍👩‍👧", "Größe", "日本語", "\u2028", "\ufffd", ".hidden", "a.tmp", "...", "undefined", strings.Repeat("ä", 100),
}

type kind string

type flag bool

// storedValues are converted to JSON in all the ways there are.
var storedValues = []any{
	nil, true, 0, -1, 1.5, 1e300, uint64(math.MaxUint64), int64(math.MinInt64), "", "text", kind("named"), "<&>\u2028\u2029\x00\"\\", "a\xffb",
	[]byte("bytes"), []int(nil), []int{}, map[string]any{}, map[string]int{"z": 1, "a": 2, "<": 3}, struct{}{},
	struct {
		Name   string `json:"name"`
		Hidden string `json:"-"`
		Empty  *int   `json:",omitempty"`
		Picked time.Time
	}{Name: "Pêar <&>", Hidden: "x", Picked: time.Date(2024, 5, 1, 10, 0, 0, 1, time.FixedZone("", 7200))},
	json.Number("12345678901234567890.123"),
	json.RawMessage(`{"b":1,"a":2,"b":3,"n":1E400}`),
	json.RawMessage("[ 1 ,\n\t2 ]"),
	json.RawMessage(`"<\u003c\/é\u00e9"`),
	json.RawMessage("\"\xff\""),
	json.RawMessage(nil),
	opendivdb.Document{ID: "inner", Data: json.RawMessage("1")},
	strings.Repeat("large ", 1<<15),
}

// fieldValues are the values that the field F of the documents in a collection has. An empty text means that the document does
// not have the field.
var fieldValues = map[string][]string{
	"Integers": {"5", "-3", "0", "9007199254740993", "9007199254740992", "18446744073709551615", "-9223372036854775808", "12345678901234567890123", "5"},
	"Floats":   {"5.0", "0.1", "-0", "1e2", "1.7976931348623157e308", "1e400", "5", "16777217"},
	"Texts":    {`"b"`, `"a"`, `""`, `"B"`, `"ä"`, `"🍎"`, `"5"`, `"\u003c"`},
	"Times":    {`"2024-05-01T10:00:00Z"`, `"2024-05-01T10:00:00.5Z"`, `"2024-05-01T12:00:00.000000001+02:00"`, `"1969-12-31T23:59:59.5Z"`, `"9999-12-31T23:59:59Z"`},
	"Flags":    {"true", "false", "true"},
	"Mixed":    {"1", `"1"`, "true"},
	"Partly":   {"2", "null", "", "1"},
	"Nested":   {`{"F":1}`, "[1]"},
}

func fieldCollections() (names []string) {
	for name := range fieldValues {
		names = append(names, name)
	}
	slices.Sort(names)
	return append(names, "Other")
}

func (p *place) writeFields() {
	p.t.Helper()
	for name, values := range fieldValues {
		var documents []string
		for _, value := range values {
			document := `{"G":1}`
			if value != "" {
				document = `{"F":` + value + `}`
			}
			documents = append(documents, document)
		}
		p.writeJSON(name, documents...)
	}
	p.writeJSON("Other", "1", "null", "[]", `"F"`, "{}")
}

// filterValues have every type that a filter accepts, and some that it does not.
var filterValues = []any{
	5, -3, int8(5), int16(5), int32(5), int64(9007199254740993), int64(math.MinInt64), uint(5), uint8(5), uint16(5), uint32(5), uint64(math.MaxUint64), uintptr(5),
	5.0, 0.1, float32(0.1), float32(16777216), math.Copysign(0, -1), math.MaxFloat64, math.Inf(1), math.Inf(-1), math.NaN(), 9007199254740992.0,
	"a", "", "B", "ä", "🍎", "5", "<", "true", "2024-05-01T10:00:00Z", kind("b"),
	true, false, flag(true),
	time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC), time.Date(2024, 5, 1, 12, 0, 0, 1, time.FixedZone("", 7200)), time.Date(1969, 12, 31, 23, 59, 59, 5e8, time.UTC),
	time.Time{}, time.Date(20000, 1, 1, 0, 0, 0, 0, time.UTC),
	nil, []int{1}, map[string]int{}, struct{}{}, json.Number("5"), time.Second, new(int), complex(1, 0), []byte("a"),
}

// TestSameBehaviour is the proof that a program can move from the package to a server without a difference.
func TestSameBehaviour(t *testing.T) {
	for _, same := range sameBehaviour {
		t.Run(same.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var databases [2]*opendivdb.Database
				var folders [2]string
				for index := range databases {
					folders[index] = t.TempDir()
					var err error
					if same.replica {
						var replica *opendivdb.Replica
						if replica, err = opendivdb.OpenReplica(opendivdb.Config{Path: folders[index]}); err == nil {
							databases[index] = replica.Database()
						}
					} else {
						databases[index], err = opendivdb.Open(opendivdb.Config{Path: folders[index]})
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				running := newSetup(t)
				running.serve(t, databases[1])
				embedded := &place{anyDatabase: embeddedDatabase{databases[0]}, folder: folders[0], t: t}
				remote := &place{anyDatabase: remoteDatabase{running.connect(t), t.Context()}, folder: folders[1], t: t}
				// No time passes in between, so both use the same times.
				same.run(embedded)
				same.run(remote)
				compareNotes(t, embedded.notes, remote.notes)
				if same.want != "" {
					expectNotes(t, embedded.notes, same.want)
				}
			})
		})
	}
}

func compareNotes(t *testing.T, embedded, remote []note) {
	t.Helper()
	if len(embedded) != len(remote) || len(embedded) == 0 {
		t.Fatalf("the package returned %d results, and the SDK %d", len(embedded), len(remote))
	}
	for index, want := range embedded {
		got := remote[index]
		// The errors have the same meaning, but the text from the SDK also says what the server was asked for.
		sameErrors := (want.err == nil) == (got.err == nil) && (want.err == nil || want.String() == got.String())
		if want.step != got.step || !sameErrors || !reflect.DeepEqual(want.documents, got.documents) {
			t.Errorf("%.200s: the package returned %.300s (%.300v), and the SDK %.60s: %.300s (%.300v)", want.step, want, want.err, got.step, got, got.err)
		}
	}
}

func expectNotes(t *testing.T, notes []note, want string) {
	t.Helper()
	lines := strings.Split(strings.ReplaceAll(want, "\t", ""), "\n")
	for index, note := range notes {
		if index >= len(lines) || note.String() != lines[index] {
			t.Errorf("result %d (%.100s) is %.200s (%.300v), want the lines %q", index, note.step, note, note.err, lines)
			return
		}
	}
}

// JSON cannot hold texts that are not valid UTF-8, so the SDK refuses them. The package finds nothing with them.
func TestFiltersThatCannotBeSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		fruits := running.open(t).Collection("Fruits")
		for name, query := range map[string]*Query{
			"value":         fruits.Where("F", opendivdb.Equal, "\xff"),
			"field":         fruits.Where("\xff", opendivdb.Equal, 1),
			"order":         fruits.OrderBy("\xff", opendivdb.Ascending),
			"type of value": fruits.Where("F", opendivdb.Equal, []int{1}),
			"broken start":  fruits.OrderBy("F", opendivdb.Ascending).After(opendivdb.Document{ID: "a", Data: json.RawMessage("{")}),
		} {
			if _, err := query.Documents(t.Context()); !errors.Is(err, opendivdb.ErrInvalidFilter) {
				t.Errorf("%s: the query returned %v, want ErrInvalidFilter", name, err)
			}
		}
		if running.Dialed() != 0 {
			t.Error("something was sent")
		}
		if _, err := running.database.Collection("Fruits").Where("F", opendivdb.Equal, "\xff").Documents(); err != nil {
			t.Errorf("the package returned %v", err)
		}
	})
}
