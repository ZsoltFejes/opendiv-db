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

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
	"github.com/google/uuid"
)

// These interfaces have what the package and the SDK have in common, without the contexts.
type (
	anyDatabase interface {
		Collection(name string) anyCollection
		Collections() ([]opendivdb.CollectionState, error)
		DeleteCollection(name string) error
		RestoreCollection(name string) error
		DeletedCollections() ([]opendivdb.DeletedCollection, error)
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
		Subscribe() (anySubscription, error)
	}
	anyQuery interface {
		OrderBy(field string, direction opendivdb.Direction) anyQuery
		Limit(count int) anyQuery
		After(document opendivdb.Document) anyQuery
		Documents() ([]opendivdb.Document, error)
		Subscribe() (anySubscription, error)
	}
	anySubscription interface {
		Next(ctx context.Context) ([]opendivdb.Document, error)
		Unsubscribe()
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
func (c embeddedCollection) Subscribe() (anySubscription, error) {
	return c.Collection.Subscribe()
}
func (q embeddedQuery) Subscribe() (anySubscription, error) {
	return q.Query.Subscribe()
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
func (d remoteDatabase) DeleteCollection(name string) error {
	return d.Database.DeleteCollection(d.ctx, name)
}
func (d remoteDatabase) RestoreCollection(name string) error {
	return d.Database.RestoreCollection(d.ctx, name)
}
func (d remoteDatabase) DeletedCollections() ([]opendivdb.DeletedCollection, error) {
	return d.Database.DeletedCollections(d.ctx)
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
func (c remoteCollection) Subscribe() (anySubscription, error) {
	return c.Collection.Subscribe(c.ctx)
}
func (q remoteQuery) Subscribe() (anySubscription, error) {
	return q.Query.Subscribe(q.ctx)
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
	// replica is nil if the database can be changed.
	replica *opendivdb.Replica
	t       *testing.T
	notes   []note
}

type note struct {
	step      string
	documents []opendivdb.Document
	err       error
}

// comparedErrors are the errors that both ways have to return in the same situations.
var comparedErrors = map[string]error{
	"not found":          opendivdb.ErrNotFound,
	"changed":            opendivdb.ErrChanged,
	"invalid name":       opendivdb.ErrInvalidName,
	"unreadable":         opendivdb.ErrUnreadable,
	"invalid filter":     opendivdb.ErrInvalidFilter,
	"read-only":          opendivdb.ErrReadOnly,
	"unavailable":        opendivdb.ErrUnavailable,
	"unsubscribed":       opendivdb.ErrSubscriptionClosed,
	"canceled":           context.Canceled,
	"collection deleted": opendivdb.ErrCollectionDeleted,
	"collection missing": opendivdb.ErrCollectionMissing,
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

// damage damages a document that is there.
func (p *place) damage(collection, id string) {
	p.t.Helper()
	testdamage.Collection{Folder: filepath.Join(p.folder, collection)}.Document(p.t, id)
}

// subscribe returns a subscription that ends with the case.
func (p *place) subscribe(source interface {
	Subscribe() (anySubscription, error)
}) anySubscription {
	p.t.Helper()
	subscription, err := source.Subscribe()
	if err != nil {
		p.t.Fatalf("Subscribe: %v", err)
	}
	p.t.Cleanup(subscription.Unsubscribe)
	return subscription
}

// next notes what Next returns, or that it is canceled if it has nothing to return. No time passes meanwhile.
func (p *place) next(step string, subscription anySubscription) []opendivdb.Document {
	synctest.Wait() // The changes so far have arrived then.
	ctx, cancel := context.WithCancel(p.t.Context())
	var documents []opendivdb.Document
	var err error
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		documents, err = subscription.Next(ctx)
	}()
	synctest.Wait()
	cancel()
	<-ended
	p.noteList(step, slices.Clone(documents), err)
	return documents
}

func (p *place) delete(collection, id string) {
	p.t.Helper()
	if err := p.Collection(collection).Delete(id); err != nil {
		p.t.Fatalf("deleting %s/%s: %v", collection, id, err)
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
			// The folder shows that the collection has the same name on the disk. That of a document is only in the content of the files.
			if _, err := os.Stat(filepath.Join(p.folder, name)); err != nil {
				p.t.Errorf("the folder of collection %q: %v", name, err)
			}
			p.noteError("delete "+name, fruits.Delete(name))
			_, err = fruits.Document(name)
			p.noteError("read again "+name, err)
		}
		p.noteCollections()
	}},
	{name: "names that only documents can have", run: func(p *place) {
		fruits := p.Collection("Fruits")
		names := []string{".", "..", "a/b", "/", "/a", "a//b", "../a", `a\b`, "a\x00b", ".opendivdb-identity", "lost+found", strings.Repeat("x", 1024), strings.Repeat("ä", 512)}
		for _, name := range names {
			written, err := fruits.Write(name, 1)
			p.note("write "+name, written, err)
			changed, err := fruits.WriteIfUnchanged(name, written, 2)
			p.note("write if unchanged "+name, changed, err)
			read, err := fruits.Document(name)
			p.note("read "+name, read, err)
		}
		documents, err := fruits.Documents()
		p.noteList("documents", documents, err)
		if len(documents) != len(names) {
			p.t.Errorf("there are %d documents, want %d", len(documents), len(names))
		}
		for _, name := range names {
			p.noteError("delete "+name, fruits.Delete(name))
			_, err = fruits.Document(name)
			p.noteError("read again "+name, err)
		}
	}},
	{name: "names that are not possible", run: func(p *place) {
		for _, name := range []string{"", "a\xffb", strings.Repeat("x", 1025), strings.Repeat("ä", 513), strings.Repeat("x", 5000)} {
			_, err := p.Collection("Fruits").Write(name, 1)
			p.noteError("write "+name, err)
			_, err = p.Collection("Fruits").WriteIfUnchanged(name, opendivdb.Document{}, 1)
			p.noteError("write if unchanged "+name, err)
			_, err = p.Collection("Fruits").Document(name)
			p.noteError("read "+name, err)
			p.noteError("delete "+name, p.Collection("Fruits").Delete(name))
		}
		for _, name := range []string{"", ".", "..", "a/b", `a\b`, "a\x00b", ".opendivdb-identity", ".OpenDivDB-", "lost+found", "a\xffb"} {
			_, err := p.Collection(name).Add(1)
			p.noteError("add to "+name, err)
			_, err = p.Collection(name).Document("apple")
			p.noteError("read from "+name, err)
			documents, err := p.Collection(name).Documents()
			p.noteList("documents of "+name, documents, err)
			documents, err = p.Collection(name).Limit(1).Documents()
			p.noteList("query of "+name, documents, err)
		}
	}, want: strings.Repeat("error invalid name\n", 5*4+10*4)},
	{name: "collection whose name is too long for the disk", run: func(p *place) {
		tooLong := p.Collection(strings.Repeat("x", 300))
		_, err := tooLong.Add(1)
		p.noteError("add", err)
		// Nothing can be there, but only creating it asks the disk.
		_, err = tooLong.Document("apple")
		p.noteError("read", err)
		documents, err := tooLong.Documents()
		p.noteList("documents", documents, err)
		p.next("subscription", p.subscribe(tooLong))
	}, want: `error invalid name
		error not found

		`},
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
			// Whether these are two collections depends on the disk.
			p.write(names[0], "first", 1)
			second, err = p.Collection(names[1]).Write("second", 1)
			p.note("write to a similar collection", second, err)
		}
		p.noteCollections()
	}},
	{name: "collections", run: func(p *place) {
		p.noteCollections()
		p.write("Fruits", "apple", 1)
		p.write("Größen", "a", 1)
		p.write("Lost", "a", 1)
		p.exchangeFolder("Lost", "Lost") // Nobody can say where a link to itself leads.
		p.noteCollections()
	}, want: `

		Fruits=
		Größen=
		Lost=
		error unavailable`},
	{name: "link that leads nowhere", run: func(p *place) {
		if err := os.Symlink(filepath.Join(p.folder, "nowhere"), filepath.Join(p.folder, "Lost")); err != nil {
			p.t.Fatal(err)
		}
		_, err := p.Collection("Lost").Write("a", 1)
		p.noteError("write", err)
	}, want: "error unavailable"},
	{name: "damaged document", run: func(p *place) {
		p.write("Fruits", "apple", 1)
		p.write("Fruits", "pear", 1)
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
		if err := p.replica.Store(opendivdb.Document{Collection: "Vegetables", ID: "carrot", Data: json.RawMessage("1")}); err != nil {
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
	{name: "subscription to a collection", run: func(p *place) {
		subscription := p.subscribe(p.Collection("Fruits"))
		p.next("empty", subscription)
		p.next("nothing happened", subscription)
		p.write("Fruits", "pear", 1)
		p.next("added", subscription)
		p.write("Fruits", "apple", 1)
		p.next("another one", subscription)
		p.write("Vegetables", "carrot", 1)
		p.next("other collection", subscription)
		p.write("Fruits", "pear", 2)
		p.next("changed", subscription)
		p.delete("Fruits", "apple")
		p.next("deleted", subscription)
		p.next("nothing happened again", subscription)
		p.next("another subscription", p.subscribe(p.Collection("Fruits")))
	}, want: `
		error canceled
		pear=1
		apple=1 pear=1
		error canceled
		apple=1 pear=2
		pear=2
		error canceled
		pear=2`},
	{name: "subscription to a query", run: func(p *place) {
		p.writeJSON("Numbers", `{"N":5}`, `{"N":3}`, `{"N":4}`, `{"N":1}`)
		subscription := p.subscribe(p.Collection("Numbers").Where("N", opendivdb.Greater, 1).OrderBy("N", opendivdb.Descending).Limit(2))
		p.next("first", subscription)
		p.write("Numbers", "d", json.RawMessage(`{"N":2}`))
		p.next("behind the limit", subscription)
		p.write("Numbers", "b", json.RawMessage(`{"N":9}`))
		p.next("moved to the front", subscription)
		p.write("Numbers", "b", json.RawMessage(`{"N":0}`))
		p.next("filtered out", subscription)
		p.write("Numbers", "e", json.RawMessage(`{"N":4}`))
		p.next("same value", subscription)
	}, want: `a={"N":5} c={"N":4}
		error canceled
		b={"N":9} a={"N":5}
		a={"N":5} c={"N":4}
		error canceled`},
	{name: "slow reader", run: func(p *place) {
		subscription := p.subscribe(p.Collection("Fruits"))
		p.write("Fruits", "apple", 0)
		p.next("before the first call", subscription)
		for number := range 10 {
			p.write("Fruits", "apple", number)
			synctest.Wait()
		}
		p.next("latest", subscription)
		p.next("only once", subscription)
		p.write("Fruits", "pear", 1)
		synctest.Wait()
		p.delete("Fruits", "pear")
		p.next("there and back", subscription)
	}, want: `apple=0
		apple=9
		error canceled
		error canceled`},
	{name: "subscription goes on after a failed query", run: func(p *place) {
		p.writeJSON("Numbers", `{"N":5}`)
		subscription := p.subscribe(p.Collection("Numbers").Where("N", opendivdb.Greater, 1))
		p.next("first", subscription)
		p.write("Numbers", "b", json.RawMessage(`{"N":"text"}`))
		p.next("failed", subscription)
		p.next("returned once", subscription)
		p.write("Numbers", "a", json.RawMessage(`{"N":6}`))
		p.next("failed again", subscription)
		p.next("returned once again", subscription)
		p.write("Numbers", "a", json.RawMessage(`{"N":5}`))
		synctest.Wait()
		p.delete("Numbers", "b")
		p.next("same result as before", subscription)
		p.write("Numbers", "b", json.RawMessage(`{"N":"text"}`))
		synctest.Wait()
		p.delete("Numbers", "b")
		p.next("failed between two calls", subscription)
	}, want: `a={"N":5}
		error invalid filter
		error canceled
		error invalid filter
		error canceled
		a={"N":5}
		error canceled`},
	{name: "subscription to a query that fails at first", run: func(p *place) {
		p.write("Fruits", "apple", 1)
		p.write("Fruits", "pear", 1)
		p.damage("Fruits", "pear")
		subscription := p.subscribe(p.Collection("Fruits"))
		p.next("failed", subscription)
		p.write("Fruits", "pear", 2)
		p.next("repaired", subscription)
	}, want: `error unreadable
		apple=1 pear=2`},
	{name: "subscriptions that are not possible", run: func(p *place) {
		for _, name := range []string{"", "..", "a/b"} {
			_, err := p.Collection(name).Subscribe()
			p.noteError("collection "+name, err)
			_, err = p.Collection(name).Limit(1).Subscribe()
			p.noteError("query "+name, err)
		}
		fruits := p.Collection("Fruits")
		for _, query := range []anyQuery{fruits.Limit(0), fruits.Where("N", "~", 1), fruits.Where("N", opendivdb.Equal, []int{1}), fruits.OrderBy("N", "up"), fruits.Limit(1).After(opendivdb.Document{ID: "a"})} {
			_, err := query.Subscribe()
			p.noteError("invalid query", err)
		}
	}, want: strings.Repeat("error invalid name\n", 6) + strings.Repeat("error invalid filter\n", 5)},
	{name: "unsubscribing", run: func(p *place) {
		fruits := p.Collection("Fruits")
		subscription, other := p.subscribe(fruits), p.subscribe(fruits)
		p.next("first", subscription)
		p.next("first of the other", other)
		ended := make(chan error)
		for range 3 {
			go func() { _, err := subscription.Next(p.t.Context()); ended <- err }()
		}
		synctest.Wait()
		p.write("Vegetables", "carrot", 1)
		subscription.Unsubscribe()
		for range 3 {
			p.noteError("waiting", <-ended)
		}
		subscription.Unsubscribe()
		p.write("Fruits", "apple", 1)
		p.next("after the end", subscription)
		canceled, cancel := context.WithCancel(p.t.Context())
		cancel()
		_, err := subscription.Next(canceled)
		p.noteError("with a context that has ended", err)
		p.next("the other", other)
		p.write("Fruits", "apple", 2)
		synctest.Wait()
		other.Unsubscribe()
		p.next("result that nobody asked for", other)
	}, want: `

		error unsubscribed
		error unsubscribed
		error unsubscribed
		error unsubscribed
		error unsubscribed
		apple=1
		error unsubscribed`},
	{name: "context of Next", run: func(p *place) {
		subscription := p.subscribe(p.Collection("Fruits"))
		p.write("Fruits", "apple", 1)
		synctest.Wait()
		canceled, cancel := context.WithCancel(p.t.Context())
		cancel()
		for range 50 { // A random choice between the result and the end would often pass.
			_, err := subscription.Next(canceled)
			p.noteError("ended before", err)
		}
		p.next("nothing is lost", subscription)
		waiting, cancel := context.WithCancel(p.t.Context())
		ended := make(chan error)
		for range 3 {
			go func() { _, err := subscription.Next(waiting); ended <- err }()
		}
		synctest.Wait()
		cancel()
		for range 3 {
			p.noteError("ended while waiting", <-ended)
		}
		p.write("Fruits", "apple", 2)
		p.next("after that", subscription)
	}, want: strings.Repeat("error canceled\n", 50) + "apple=1\n" + strings.Repeat("error canceled\n", 3) + "apple=2"},
	{name: "several calls of Next at the same time", run: func(p *place) {
		subscription := p.subscribe(p.Collection("Fruits"))
		p.next("first", subscription)
		ctx, cancel := context.WithCancel(p.t.Context())
		results := make(chan note, 4)
		for range 4 {
			go func() {
				documents, err := subscription.Next(ctx)
				results <- note{documents: documents, err: err}
			}()
		}
		for number := range 3 { // Each result is returned to one of them.
			synctest.Wait()
			p.write("Fruits", "apple", number)
			result := <-results
			p.noteList("next", result.documents, result.err)
		}
		synctest.Wait()
		cancel()
		p.noteError("left", (<-results).err)
	}, want: `
		apple=0
		apple=1
		apple=2
		error canceled`},
	{name: "changing returned documents", run: func(p *place) {
		p.write("Fruits", "apple", "original")
		p.write("Fruits", "pear", "original")
		subscription := p.subscribe(p.Collection("Fruits"))
		change := func(documents []opendivdb.Document) {
			copy(documents[0].Data, "changed ")
			documents[0].ID = "changed"
			documents[1] = opendivdb.Document{}
		}
		first, err := subscription.Next(p.t.Context())
		if err != nil {
			p.t.Fatal(err)
		}
		change(first)
		p.next("no change", subscription)
		p.write("Fruits", "plum", 1)
		change(p.next("next", subscription))
		p.delete("Fruits", "plum")
		p.next("last", subscription)
	}},
	{name: "delete and restore a collection", run: func(p *place) {
		p.write("Fruits", "apple", 1)
		p.write("Vegetables", "leek", 2)
		fruits := p.Collection("Fruits")
		subscription := p.subscribe(fruits)
		p.next("before", subscription)
		p.noteDeleted()
		for range 2 {
			p.noteError("delete the collection", p.DeleteCollection("Fruits"))
		}
		p.noteDeleted()
		p.noteCollections()
		_, err := fruits.Write("apple", 3)
		p.noteError("write", err)
		_, err = fruits.Document("apple")
		p.noteError("document", err)
		p.noteError("delete a document", fruits.Delete("apple"))
		_, err = fruits.Where("N", opendivdb.Equal, 1).Documents()
		p.noteError("query", err)
		p.next("subscription after deleting", subscription)
		p.next("later subscription", p.subscribe(fruits))
		for range 2 {
			p.noteError("restore", p.RestoreCollection("Fruits"))
		}
		p.noteDeleted()
		p.noteCollections()
		p.next("subscription after restoring", subscription)
	}, want: `apple=1




		Fruits: 1 documents, false, 2160h0m0s=

		Vegetables=
		error collection deleted
		error collection deleted
		error collection deleted
		error collection deleted
		error collection deleted
		error collection deleted




		Fruits=
		Vegetables=
		apple=1`},
	{name: "collections that cannot be deleted or restored", run: func(p *place) {
		for _, name := range []string{"Missing", "", "a/b", "a\xffb"} {
			p.noteError("delete", p.DeleteCollection(name))
			p.noteError("restore", p.RestoreCollection(name))
		}
	}, want: strings.Repeat("error not found\n", 2) + strings.Repeat("error invalid name\n", 6)},
	{name: "delete a collection of a replica", replica: true, run: func(p *place) {
		p.noteError("delete", p.DeleteCollection("Fruits"))
		p.noteError("restore", p.RestoreCollection("Fruits"))
	}, want: "error read-only\nerror read-only"},
	{name: "missing collection", run: func(p *place) {
		p.write("Fruits", "apple", 1)
		p.exchangeFolder("Fruits", "nowhere")
		_, err := p.Collection("Fruits").Document("apple")
		p.noteError("document", err)
	}, want: "error collection missing unavailable"},
	{name: "results of subscriptions are never nil", run: func(p *place) {
		p.write("Fruits", "apple", 1)
		subscription := p.subscribe(p.Collection("Fruits"))
		p.next("first", subscription)
		p.delete("Fruits", "apple")
		for _, empty := range []anySubscription{subscription, p.subscribe(p.Collection("Missing"))} {
			if documents, err := empty.Next(p.t.Context()); documents == nil || len(documents) > 0 || err != nil {
				p.t.Errorf("Next returned %#v, %v", documents, err)
			}
		}
	}},
}

// exchangeFolder puts a link to target in the place of the folder of a collection. It does that while the collection is deleted, because its
// files are closed then.
func (p *place) exchangeFolder(collection, target string) {
	p.t.Helper()
	folder := filepath.Join(p.folder, collection)
	deleteErr := p.DeleteCollection(collection)
	moveErr := errors.Join(os.Rename(folder, filepath.Join(p.t.TempDir(), "away")), os.Symlink(target, folder))
	if err := errors.Join(deleteErr, moveErr, p.RestoreCollection(collection)); err != nil {
		p.t.Fatal(err)
	}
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

func (p *place) noteDeleted() {
	p.t.Helper()
	collections, err := p.DeletedCollections()
	if collections == nil {
		p.t.Error("the list of deleted collections is nil")
	}
	p.noteError("deleted collections", err)
	for _, deleted := range collections {
		text := fmt.Sprintf("%s: %d documents, %t, %v", deleted.Name, deleted.Documents, deleted.IsMissing, deleted.TimeLeft)
		p.note("deleted", opendivdb.Document{ID: text, UpdatedAt: deleted.DeletedAt}, nil)
	}
}

// unusualNames have a meaning in URLs, or look like something else there.
var unusualNames = []string{
	"a b", " a ", "a?b", "a&b=c", "a&collection=c", "a#b", "a%2Fb", "%2F", "%", "%zz", "a+b", "a;b", "a=b", "a:b", "~a", "a\"b", "a\tb", "a\nb",
	"🍎", "👩‍👩‍👧", "Größe", "日本語", "\u2028", "\ufffd", ".hidden", "a.tmp", "...", "undefined", strings.Repeat("ä", 100),
}

type kind string

type enabled bool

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
	true, false, enabled(true),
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
				var replicas [2]*opendivdb.Replica
				for index := range databases {
					folders[index] = t.TempDir()
					var err error
					if same.replica {
						if replicas[index], err = opendivdb.OpenReplica(opendivdb.Config{Path: folders[index]}); err == nil {
							databases[index] = replicas[index].Database()
							closeAtEnd(t, replicas[index])
						}
					} else {
						if databases[index], err = opendivdb.Open(opendivdb.Config{Path: folders[index]}); err == nil {
							closeAtEnd(t, databases[index])
						}
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				running := newSetup(t)
				running.serve(t, databases[1])
				embedded := &place{anyDatabase: embeddedDatabase{databases[0]}, folder: folders[0], replica: replicas[0], t: t}
				remote := &place{anyDatabase: remoteDatabase{running.connect(t), t.Context()}, folder: folders[1], replica: replicas[1], t: t}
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
