package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// queryRoom is how much larger than a document a query can be, because it can have a document to start after.
const queryRoom = 1 << 20

// route is how one kind of request is answered.
type route struct {
	// parameters are the names that must be in the URL.
	parameters []string
	// answer sends the answer or returns why it cannot. It must not do both.
	answer func(exchange *exchange, names names) error
}

// names says what a request is about. Which ones are empty depends on the route.
type names struct {
	collection, id string
}

func (s *Server) documentRoutes() map[string]map[string]route {
	inCollection := []string{protocol.CollectionParameter}
	ofDocument := []string{protocol.CollectionParameter, protocol.IDParameter}
	return map[string]map[string]route{
		protocol.PingPath:               {http.MethodGet: {nil, s.ping}},
		protocol.CollectionsPath:        {http.MethodGet: {nil, s.listCollections}},
		protocol.DeletedCollectionsPath: {http.MethodGet: {nil, s.listDeletedCollections}},
		protocol.CollectionPath:         {http.MethodDelete: {inCollection, changeCollection(s.database.DeleteCollection)}},
		protocol.RestorePath:            {http.MethodPost: {inCollection, changeCollection(s.database.RestoreCollection)}},
		protocol.DocumentPath: {
			http.MethodGet:    {ofDocument, s.readDocument},
			http.MethodPut:    {ofDocument, s.saveDocument},
			http.MethodDelete: {ofDocument, s.deleteDocument},
		},
		protocol.QueryPath:     {http.MethodPost: {inCollection, s.query}},
		protocol.SubscribePath: {http.MethodPost: {inCollection, s.subscribe}},
	}
}

// answer finds the route of a request and follows it.
func (s *Server) answer(exchange *exchange) error {
	methods, found := s.routes[exchange.request.URL.Path]
	if !found {
		// This is not ErrNotFound, which would say that a document does not exist.
		return exchange.failDifferently(http.StatusNotFound, "this server has no such path")
	}
	route, found := methods[exchange.request.Method]
	if !found {
		exchange.writer.Header().Set("Allow", strings.Join(slices.Sorted(maps.Keys(methods)), ", "))
		return exchange.failDifferently(http.StatusMethodNotAllowed, "this path has no such method")
	}
	names, err := route.names(exchange.request.URL)
	if err != nil {
		return err
	}
	return route.answer(exchange, names)
}

// failDifferently answers with ErrInvalidMessage, but with a status that says more.
func (e *exchange) failDifferently(status int, reason string) error {
	_, problem := protocol.ProblemOf(fmt.Errorf("%w: %s", protocol.ErrInvalidMessage, reason))
	e.fail(status, problem)
	return nil
}

// names returns ErrInvalidMessage unless the URL has exactly the parameters of the route, each once. What else is an invalid
// name is decided by the database.
func (r route) names(address *url.URL) (names, error) {
	values, err := url.ParseQuery(address.RawQuery)
	if err != nil {
		return names{}, fmt.Errorf("%w: %w", protocol.ErrInvalidMessage, err)
	}
	for _, parameter := range r.parameters {
		if len(values[parameter]) != 1 {
			return names{}, fmt.Errorf("%w: the parameter %q is needed exactly once", protocol.ErrInvalidMessage, parameter)
		}
	}
	if len(values) != len(r.parameters) {
		return names{}, fmt.Errorf("%w: it has an unknown parameter", protocol.ErrInvalidMessage)
	}
	for _, parameter := range r.parameters {
		if name := values.Get(parameter); !utf8.ValidString(name) {
			return names{}, fmt.Errorf("%w: %s %q is not valid UTF-8", opendivdb.ErrInvalidName, parameter, name)
		}
	}
	return names{collection: values.Get(protocol.CollectionParameter), id: values.Get(protocol.IDParameter)}, nil
}

func (s *Server) ping(exchange *exchange, _ names) error {
	exchange.sendNothing()
	return nil
}

func (s *Server) listCollections(exchange *exchange, _ names) error {
	states, err := s.database.Collections()
	if err != nil {
		return err
	}
	var answer protocol.CollectionsAnswer
	for _, state := range states {
		answer.Collections = append(answer.Collections, protocol.CollectionOf(state))
	}
	return exchange.send(answer)
}

func (s *Server) listDeletedCollections(exchange *exchange, _ names) error {
	deleted, err := s.database.DeletedCollections()
	if err != nil {
		return err
	}
	var answer protocol.DeletedCollectionsAnswer
	for _, collection := range deleted {
		answer.Collections = append(answer.Collections, protocol.DeletedCollection(collection))
	}
	return exchange.send(answer)
}

// changeCollection is for the routes that change a whole collection.
func changeCollection(change func(name string) error) func(*exchange, names) error {
	return func(exchange *exchange, names names) error {
		if hasCondition(exchange.request.Header) { // Whoever sends one believes that it is checked.
			return fmt.Errorf("%w: a collection cannot be deleted or restored under a condition", protocol.ErrInvalidMessage)
		}
		if err := change(names.collection); err != nil {
			return err
		}
		exchange.sendNothing()
		return nil
	}
}

func (s *Server) readDocument(exchange *exchange, names names) error {
	document, err := s.database.Collection(names.collection).Document(names.id)
	if err != nil {
		return err
	}
	return exchange.sendDocument(document)
}

func (s *Server) saveDocument(exchange *exchange, names names) error {
	condition, err := conditionOf(exchange.request.Header)
	if err != nil {
		return err
	}
	value, err := io.ReadAll(exchange.body(s.config.MaxDocumentSize))
	if err != nil {
		return err
	}
	if !json.Valid(value) {
		return fmt.Errorf("%w: the value is not valid JSON", protocol.ErrInvalidMessage)
	}
	saved, err := condition.save(s.database.Collection(names.collection), names.id, json.RawMessage(value))
	if err != nil {
		return err
	}
	return exchange.sendDocument(saved)
}

func (s *Server) deleteDocument(exchange *exchange, names names) error {
	// Without this, somebody who asks for it would believe that only a certain version is deleted.
	if hasCondition(exchange.request.Header) {
		return fmt.Errorf("%w: a document cannot be deleted under a condition", protocol.ErrInvalidMessage)
	}
	if err := s.database.Collection(names.collection).Delete(names.id); err != nil {
		return err
	}
	exchange.sendNothing()
	return nil
}

func (e *exchange) sendDocument(document opendivdb.Document) error {
	e.writer.Header().Set("ETag", protocol.TagOf(document))
	return e.send(protocol.DocumentOf(document))
}

const (
	ifMatch     = "If-Match"
	ifNoneMatch = "If-None-Match"
)

func hasCondition(header http.Header) bool {
	return len(header.Values(ifMatch))+len(header.Values(ifNoneMatch)) > 0
}

// condition says when a document may be saved. The zero value means always.
type condition struct {
	// mustBeNew means that the document must not exist.
	mustBeNew bool
	// tag is what protocol.TagOf must return for the document, or empty.
	tag string
}

// conditionOf returns ErrInvalidMessage for everything that HTTP allows but clients do not need. Ignoring it could overwrite
// what somebody else has written.
func conditionOf(header http.Header) (condition, error) {
	if !hasCondition(header) {
		return condition{}, nil
	}
	tags, others := header.Values(ifMatch), header.Values(ifNoneMatch)
	switch {
	case len(tags) == 0 && len(others) == 1 && others[0] == "*":
		return condition{mustBeNew: true}, nil
	case len(tags) == 1 && len(others) == 0 && isTag(tags[0]):
		return condition{tag: tags[0]}, nil
	}
	return condition{}, fmt.Errorf("%w: the only conditions are %s with one version in quotes, and %s with *",
		protocol.ErrInvalidMessage, ifMatch, ifNoneMatch)
}

// isTag reports whether a text is one version in quotes, and not a list of them.
func isTag(text string) bool {
	return len(text) >= 2 && text[0] == '"' && strings.IndexByte(text[1:], '"') == len(text)-2
}

// save returns ErrChanged if the document does not meet the condition.
func (c condition) save(collection *opendivdb.Collection, id string, value json.RawMessage) (opendivdb.Document, error) {
	if c.mustBeNew {
		return collection.WriteIfUnchanged(id, opendivdb.Document{}, value)
	}
	if c.tag == "" {
		return collection.Write(id, value)
	}
	previous, err := collection.Document(id)
	if err != nil || protocol.TagOf(previous) != c.tag {
		// No document is without data. The database refuses this version for the right reason, which can be another one than
		// that the document was changed, for example that the database is read-only.
		previous = opendivdb.Document{ID: id}
	}
	// Whatever changes the document from now on is noticed by the database.
	return collection.WriteIfUnchanged(id, previous, value)
}

// selected returns what the body of a request asks for.
func (s *Server) selected(exchange *exchange, names names) (selection, error) {
	var wanted protocol.Query
	if err := protocol.DecodeRequest(exchange.body(s.largestQuery()), &wanted); err != nil {
		return nil, err
	}
	return selectionOf(s.database.Collection(names.collection), wanted)
}

func (s *Server) query(exchange *exchange, names names) error {
	selected, err := s.selected(exchange, names)
	if err != nil {
		return err
	}
	ctx := exchange.request.Context()
	documents, err := exchange.session.calculate(ctx, func() ([]opendivdb.Document, error) { return resultOf(ctx, selected) })
	if ctx.Err() != nil {
		panic(http.ErrAbortHandler) // Nobody waits for the answer any more.
	}
	if err != nil {
		return err
	}
	return exchange.send(protocol.DocumentsAnswerOf(documents))
}

// resultOf stops when ctx ends. Documents would go on to the end, although nobody waits for the result any more.
func resultOf(ctx context.Context, selected selection) ([]opendivdb.Document, error) {
	subscription, err := selected.Subscribe()
	if err != nil {
		return nil, err
	}
	defer subscription.Unsubscribe()
	return subscription.Next(ctx)
}

func (s *Server) largestQuery() int64 {
	return s.config.MaxDocumentSize + min(queryRoom, math.MaxInt64-s.config.MaxDocumentSize)
}

// selection is a collection or a query, which have these methods in common.
type selection interface {
	OrderBy(field string, direction opendivdb.Direction) *opendivdb.Query
	Limit(count int) *opendivdb.Query
	Subscribe() (*opendivdb.Subscription, error)
}

// selectionOf returns ErrInvalidFilter for what only the message can have wrong. The rest is checked by the database.
func selectionOf(collection *opendivdb.Collection, wanted protocol.Query) (selection, error) {
	var selected selection = collection
	if wanted.Where != nil {
		value, err := wanted.Where.Value.Restore()
		if err != nil {
			return nil, err
		}
		selected = collection.Where(wanted.Where.Field, wanted.Where.Operator, value)
	}
	if wanted.OrderBy != nil {
		selected = selected.OrderBy(wanted.OrderBy.Field, wanted.OrderBy.Direction)
	}
	if wanted.Limit != nil {
		selected = selected.Limit(*wanted.Limit)
	}
	if wanted.After != nil {
		query, isQuery := selected.(*opendivdb.Query)
		if !isQuery {
			return nil, fmt.Errorf("%w: there is a document to start after, but no order", opendivdb.ErrInvalidFilter)
		}
		selected = query.After(opendivdb.Document{ID: wanted.After.ID, Data: wanted.After.Data})
	}
	return selected, nil
}
