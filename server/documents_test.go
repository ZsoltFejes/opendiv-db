package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

func TestDocumentRequests(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client := running.client(t, version)
		apple := documentTarget("Fruits", "apple")

		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent || received.content != "" {
			t.Errorf("ping returned %+v", received)
		}
		expectProblem(t, "missing document", client.ask(t, http.MethodGet, apple, ""), http.StatusNotFound, opendivdb.ErrNotFound)

		// The server stores the same as the package, which keeps the numbers and the order of the fields.
		value := `{"b":12345678901234567890123, "a":"` + "<&> \u2028 \xff" + `"}`
		written := client.ask(t, http.MethodPut, apple, value).document(t)
		stored, err := running.database.Collection("Fruits").Document("apple")
		if err != nil || protocol.VersionOf(written) != protocol.VersionOf(stored) {
			t.Errorf("the answer to writing has %+v, and the file has %+v, %v", written, stored, err)
		}
		direct := running.write(t, "Fruits", "directly", json.RawMessage(value))
		if !bytes.HasPrefix(stored.Data, []byte(`{"b":12345678901234567890123,"a":"`)) || !bytes.Equal(stored.Data, direct.Data) {
			t.Errorf("the file has %q, want %q", stored.Data, direct.Data)
		}
		if read := client.ask(t, http.MethodGet, apple, "").document(t); protocol.VersionOf(read) != protocol.VersionOf(stored) {
			t.Errorf("reading returned %+v, and the file has %+v", read, stored)
		}

		for range 2 { // Deleting again is not an error.
			if received := client.ask(t, http.MethodDelete, apple, ""); received.status != http.StatusNoContent || received.content != "" {
				t.Errorf("deleting returned %+v", received)
			}
		}
		if _, err := running.database.Collection("Fruits").Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
			t.Errorf("the deleted document returned %v", err)
		}
	})
}

func TestCollectionsRequest(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client := running.client(t, version)
		list := func() (listed []string) {
			t.Helper()
			var received protocol.CollectionsAnswer
			content := client.ask(t, http.MethodGet, protocol.CollectionsPath, "").content
			if err := protocol.Decode(strings.NewReader(content), &received); err != nil || received.Collections == nil {
				t.Fatalf("the answer is %q, %v", content, err)
			}
			for _, collection := range received.Collections {
				text := collection.Name
				if collection.Problem != nil {
					text += " " + collection.Problem.Code
				}
				listed = append(listed, text)
			}
			return listed
		}
		if listed := list(); len(listed) != 0 {
			t.Errorf("an empty database has %q", listed)
		}
		running.write(t, "Größen", "a", 1)
		running.write(t, "Fruits", "a", 1)
		running.write(t, "Lost", "a", 1)
		want := []string{"Fruits", "Größen", "Lost unavailable"}
		// Nobody can say where a link to itself leads. While the collection is deleted, its files are closed, so its folder can be exchanged.
		lost := filepath.Join(running.folder, "Lost")
		deleteErr := running.database.DeleteCollection("Lost")
		moveErr := errors.Join(os.Rename(lost, filepath.Join(t.TempDir(), "away")), os.Symlink(lost, lost))
		if err := errors.Join(deleteErr, moveErr, running.database.RestoreCollection("Lost")); err != nil {
			t.Fatal(err)
		}
		if listed := list(); !slices.Equal(listed, want) {
			t.Errorf("the list is %q, want %q", listed, want)
		}
	})
}

func TestQueryRequests(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		for id, number := range map[string]int{"a": 3, "b": 1, "c": 2, "d": 2, "e": 4} {
			running.write(t, "Fruits", id, map[string]any{"Number": number})
		}
		running.write(t, "Mixed", "a", map[string]any{"Number": 1})
		running.write(t, "Mixed", "b", map[string]any{"Number": "1"})
		client := running.client(t, version)
		for body, want := range map[string][]string{
			`{}`: {"a", "b", "c", "d", "e"},
			`{"where":{"field":"Number","operator":">=","value":{"type":"integer","text":"3"}}}`: {"a", "e"},
			`{"order_by":{"field":"Number","direction":"descending"}}`:                           {"e", "a", "c", "d", "b"},
			`{"limit":2}`: {"a", "b"},
			`{"where":{"field":"Number","operator":">","value":{"type":"integer","text":"1"}},"limit":1}`:                                                                                    {"a"},
			`{"order_by":{"field":"Number","direction":"ascending"},"limit":2,"after":{"ID":"c","Data":{"Number":2}}}`:                                                                       {"d", "a"},
			`{"where":{"field":"Number","operator":"<","value":{"type":"float","text":"3.5"}},"order_by":{"field":"Number","direction":"ascending"},"after":{"ID":"d","Data":{"Number":2}}}`: {"a"},
		} {
			if ids := client.ask(t, http.MethodPost, queryTarget("Fruits"), body).documents(t); !slices.Equal(ids, want) {
				t.Errorf("%s returned %q, want %q", body, ids, want)
			}
		}
		if ids := client.ask(t, http.MethodPost, queryTarget("Vegetables"), `{}`).documents(t); len(ids) != 0 {
			t.Errorf("a missing collection has %q", ids)
		}
		for _, body := range []string{
			`{"limit":0}`,
			`{"limit":-1}`,
			`{"where":{"field":"Number","operator":"~","value":{"type":"integer","text":"3"}}}`,
			`{"where":{"field":"Number","operator":"==","value":{"type":"integer","text":"x"}}}`,
			`{"where":{"field":"Number","operator":"==","value":{"type":"list","text":"3"}}}`,
			`{"order_by":{"field":"Number","direction":"up"}}`,
			`{"after":{"ID":"c","Data":{"Number":2}}}`,
			`{"limit":1,"after":{"ID":"c","Data":{"Number":2}}}`,
			`{"where":{"field":"Number","operator":">","value":{"type":"integer","text":"1"}},"after":{"ID":"c","Data":{"Number":2}}}`,
			`{"order_by":{"field":"Number","direction":"ascending"},"after":{"ID":"c","Data":{}}}`,
			`{"order_by":{"field":"Number","direction":"ascending"},"after":{"ID":"c"}}`,
		} {
			expectProblem(t, body, client.ask(t, http.MethodPost, queryTarget("Fruits"), body), http.StatusBadRequest, opendivdb.ErrInvalidFilter)
		}
		order := `{"order_by":{"field":"Number","direction":"ascending"}}`
		expectProblem(t, "mixed types", client.ask(t, http.MethodPost, queryTarget("Mixed"), order), http.StatusBadRequest, opendivdb.ErrInvalidFilter)
	})
}

func TestSavingUnderCondition(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client := running.client(t, version)
		apple := documentTarget("Fruits", "apple")
		first := client.ask(t, http.MethodPut, apple, `1`, "If-None-Match", "*").document(t)
		expectProblem(t, "creating again", client.ask(t, http.MethodPut, apple, `2`, "If-None-Match", "*"),
			http.StatusPreconditionFailed, opendivdb.ErrChanged)
		running.expectData(t, "Fruits", "apple", "1")

		time.Sleep(time.Second)
		second := client.ask(t, http.MethodPut, apple, `2`, "If-Match", protocol.TagOf(first)).document(t)
		if string(second.Data) != "2" || !second.UpdatedAt.After(first.UpdatedAt) {
			t.Errorf("saving returned %+v", second)
		}
		for name, tag := range map[string]string{
			"old version":     protocol.TagOf(first),
			"unknown version": `"another, or so"`,
			"empty version":   `""`,
		} {
			expectProblem(t, name, client.ask(t, http.MethodPut, apple, `3`, "If-Match", tag), http.StatusPreconditionFailed, opendivdb.ErrChanged)
		}
		running.expectData(t, "Fruits", "apple", "2")

		client.ask(t, http.MethodDelete, apple, "")
		for _, document := range []opendivdb.Document{second, {}} {
			expectProblem(t, "missing document", client.ask(t, http.MethodPut, apple, `3`, "If-Match", protocol.TagOf(document)),
				http.StatusPreconditionFailed, opendivdb.ErrChanged)
		}
		if _, err := running.database.Collection("Fruits").Document("apple"); !errors.Is(err, opendivdb.ErrNotFound) {
			t.Errorf("the deleted document returned %v", err)
		}
	})
}

// A condition that the server does not understand must never lead to saving or deleting without one.
func TestUnclearConditions(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		tag := protocol.TagOf(running.write(t, "Fruits", "apple", 1))
		client := running.client(t, version)
		bare := strings.Trim(tag, `"`)
		for _, headers := range [][]string{
			{"If-Match", "*"},
			{"If-Match", ""},
			{"If-Match", bare},
			{"If-Match", `"`},
			{"If-Match", `"` + bare},
			{"If-Match", "W/" + tag},
			{"If-Match", tag + ", " + tag},
			{"If-Match", tag + `, "other"`},
			{"If-Match", tag, "If-Match", tag},
			{"If-None-Match", tag},
			{"If-None-Match", ""},
			{"If-None-Match", `"*"`},
			{"If-None-Match", "*", "If-None-Match", "*"},
			{"If-Match", tag, "If-None-Match", "*"},
			{"If-Match", tag, "If-None-Match", tag},
		} {
			for _, id := range []string{"apple", "missing"} {
				received := client.ask(t, http.MethodPut, documentTarget("Fruits", id), `2`, headers...)
				expectProblem(t, fmt.Sprintf("saving %s with %q", id, headers), received, http.StatusBadRequest, protocol.ErrInvalidMessage)
			}
		}
		for _, headers := range [][]string{{"If-Match", tag}, {"If-None-Match", "*"}} {
			received := client.ask(t, http.MethodDelete, documentTarget("Fruits", "apple"), "", headers...)
			expectProblem(t, fmt.Sprintf("deleting with %q", headers), received, http.StatusBadRequest, protocol.ErrInvalidMessage)
		}
		running.expectData(t, "Fruits", "apple", "1")
		if documents, err := running.database.Collection("Fruits").Documents(); err != nil || len(documents) != 1 {
			t.Errorf("the collection has %v, %v, want only the apple", documents, err)
		}
	})
}

// Whoever sends a condition believes that something is only changed if it is met.
func TestCollectionsHaveNoConditions(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		running.write(t, "Herbs", "basil", 1)
		if err := running.database.DeleteCollection("Herbs"); err != nil {
			t.Fatal(err)
		}
		client := running.client(t, version)
		for _, headers := range [][]string{{"If-Match", `"x"`}, {"If-None-Match", "*"}} {
			for name, received := range map[string]answer{
				"deleting":  client.ask(t, http.MethodDelete, protocol.CollectionPath+"?collection=Fruits", "", headers...),
				"restoring": client.ask(t, http.MethodPost, protocol.RestorePath+"?collection=Herbs", "", headers...),
			} {
				expectProblem(t, fmt.Sprintf("%s with %q", name, headers), received, http.StatusBadRequest, protocol.ErrInvalidMessage)
			}
		}
		running.expectData(t, "Fruits", "apple", "1")
		if deleted, err := running.database.DeletedCollections(); err != nil || len(deleted) != 1 || deleted[0].Name != "Herbs" {
			t.Errorf("the deleted collections are %v, %v, want only Herbs", deleted, err)
		}
	})
}

func TestTwoClientsWithTheSameVersion(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		clients := []*client{running.client(t, version), running.client(t, version)}
		for _, condition := range []string{"If-None-Match", "If-Match"} {
			for round := range 50 {
				target, value := documentTarget("Fruits", fmt.Sprint(condition, round)), "*"
				if condition == "If-Match" {
					value = clients[0].ask(t, http.MethodPut, target, `"before"`).header.Get("ETag")
				}
				var both sync.WaitGroup
				answers := make([]answer, len(clients))
				for number, client := range clients {
					both.Go(func() {
						answers[number] = client.ask(t, http.MethodPut, target, fmt.Sprint(number), condition, value)
					})
				}
				both.Wait()
				if answers[0].status != http.StatusOK {
					slices.Reverse(answers)
				}
				saved := answers[0].document(t)
				expectProblem(t, "the slower client", answers[1], http.StatusPreconditionFailed, opendivdb.ErrChanged)
				running.expectData(t, saved.Collection, saved.ID, string(saved.Data))
			}
		}
	})
}

func TestNames(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client := running.client(t, version)
		for _, name := range []string{"a b", "a+b", "a?b&c=d#e", "%2F", "100%", "😀", "é", ";", `"`, "..."} {
			saved := client.ask(t, http.MethodPut, documentTarget(name, name), `1`).document(t)
			if saved.Collection != name || saved.ID != name {
				t.Errorf("%q was saved as %q/%q", name, saved.Collection, saved.ID)
			}
			running.expectData(t, name, name, "1")
			if ids := client.ask(t, http.MethodPost, queryTarget(name), `{}`).documents(t); !slices.Equal(ids, []string{name}) {
				t.Errorf("collection %q has %q", name, ids)
			}
		}
		for _, id := range []string{".", "..", "a/b", "/", `a\b`, "a\x00b", ".opendivdb-identity", strings.Repeat("x", 1024)} {
			saved := client.ask(t, http.MethodPut, documentTarget("Fruits", id), `1`).document(t)
			if read := client.ask(t, http.MethodGet, documentTarget("Fruits", id), "").document(t); saved.ID != id || read.ID != id {
				t.Errorf("%.20q was saved as %.20q and read as %.20q", id, saved.ID, read.ID)
			}
			running.expectData(t, "Fruits", id, "1")
			client.ask(t, http.MethodDelete, documentTarget("Fruits", id), "")
			expectProblem(t, "deleted document", client.ask(t, http.MethodGet, documentTarget("Fruits", id), ""), http.StatusNotFound, opendivdb.ErrNotFound)
		}
		for _, name := range []string{"\xff", "a\xffb", "", ".", "..", "a/b", `a\b`, "a\x00b", ".opendivdb-", ".opendivdb-identity", strings.Repeat("x", 1025), strings.Repeat("x", 5000)} {
			// Some names are reserved only for collections, or only for documents.
			_, collectionErr := running.database.Collection(name).Documents()
			_, documentErr := running.database.Collection("Fruits").Document(name)
			notText, targets := !utf8.ValidString(name), map[string]string{}
			if errors.Is(documentErr, opendivdb.ErrInvalidName) || notText {
				targets["ID"] = documentTarget("Fruits", name)
			}
			if errors.Is(collectionErr, opendivdb.ErrInvalidName) || notText {
				targets["collection"] = documentTarget(name, "apple")
				received := client.ask(t, http.MethodPost, queryTarget(name), `{}`)
				expectProblem(t, fmt.Sprintf("query of %.20q", name), received, http.StatusBadRequest, opendivdb.ErrInvalidName)
			}
			if len(targets) == 0 {
				t.Errorf("the database accepts the name %.20q", name)
			}
			for kind, target := range targets {
				for method, headers := range map[string][]string{
					http.MethodGet: nil, http.MethodPut: nil, http.MethodDelete: nil, "PUT ": {"If-None-Match", "*"}, "PUT  ": {"If-Match", `"x"`},
				} {
					method = strings.TrimSpace(method)
					received := client.ask(t, method, target, `1`, headers...)
					expectProblem(t, fmt.Sprintf("%s with %q and the %s %.20q", method, headers, kind, name), received, http.StatusBadRequest, opendivdb.ErrInvalidName)
				}
			}
		}
	})
}

func TestRequestsThatDoNotExist(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		client := running.client(t, version)
		for _, target := range []string{"/", "/v1", "/v1/", "/v1/ping/", "//v1/ping", "/v1/../v1/ping", "/v1/Ping", "/v2/ping"} {
			expectProblem(t, target, client.ask(t, http.MethodGet, target, ""), http.StatusNotFound, protocol.ErrInvalidMessage)
		}
		for target, allowed := range map[string]string{
			protocol.PingPath:                 "GET",
			protocol.CollectionsPath:          "GET",
			documentTarget("Fruits", "apple"): "DELETE, GET, PUT",
			queryTarget("Fruits"):             "POST",
		} {
			for _, method := range []string{http.MethodPatch, http.MethodOptions, http.MethodPost, http.MethodGet, "UNKNOWN"} {
				if strings.Contains(allowed, method) {
					continue
				}
				received := client.ask(t, method, target, "2")
				expectProblem(t, method+" "+target, received, http.StatusMethodNotAllowed, protocol.ErrInvalidMessage)
				if got := received.header.Get("Allow"); got != allowed {
					t.Errorf("%s allows %q, want %q", target, got, allowed)
				}
			}
		}
		running.expectData(t, "Fruits", "apple", "1")
	})
}

func TestUnclearParameters(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		client := running.client(t, version)
		for path, queries := range map[string][]string{
			protocol.DocumentPath: {
				"", "?collection=Fruits", "?id=apple", "?collection=Fruits&id=apple&id=apple", "?collection=Fruits&id=apple&collection=Vegetables",
				"?collection=Fruits&id=apple&limit=1", "?collection=Fruits&ID=apple", "?collection=Fruits&id=%zz", "?collection=Fruits;id=apple",
				"?collection=Fruits&id=apple;pear", "?collection=Fruits&id=apple&=",
			},
			protocol.QueryPath:       {"", "?collection=Fruits&collection=Fruits", "?collection=Fruits&id=apple"},
			protocol.PingPath:        {"?a=b", "?collection=Fruits"},
			protocol.CollectionsPath: {"?collection=Fruits"},
		} {
			for _, query := range queries {
				methods := []string{http.MethodGet}
				switch path {
				case protocol.DocumentPath:
					methods = []string{http.MethodGet, http.MethodPut, http.MethodDelete}
				case protocol.QueryPath:
					methods = []string{http.MethodPost}
				}
				for _, method := range methods {
					received := client.ask(t, method, path+query, "{}")
					expectProblem(t, method+" "+path+query, received, http.StatusBadRequest, protocol.ErrInvalidMessage)
				}
			}
		}
		running.expectData(t, "Fruits", "apple", "1")
	})
}

func TestBrokenBodies(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		client := running.client(t, version)
		for _, body := range []string{"", " ", "{", `{"a":1}}`, "1 2", "'a'", "\xff", "{} // no"} {
			received := client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), body)
			expectProblem(t, fmt.Sprintf("value %q", body), received, http.StatusBadRequest, protocol.ErrInvalidMessage)
		}
		for _, body := range []string{"", "[]", "{", "{} {}", `{"skip":1}`, `{"limit":"1"}`} {
			received := client.ask(t, http.MethodPost, queryTarget("Fruits"), body)
			expectProblem(t, fmt.Sprintf("query %q", body), received, http.StatusBadRequest, protocol.ErrInvalidMessage)
		}
		running.expectData(t, "Fruits", "apple", "1")
		for _, body := range []string{"null", " \n[1, 2]\n"} {
			client.ask(t, http.MethodPut, documentTarget("Fruits", "pear"), body).document(t)
		}
		running.expectData(t, "Fruits", "pear", "[1,2]")
	})
}

func TestErrorsOfTheDatabase(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client := running.client(t, version)
		running.write(t, "Fruits", "apple", 1)
		running.damage(t, "Fruits", "damaged", 1)
		for name, received := range map[string]answer{
			"reading":               client.ask(t, http.MethodGet, documentTarget("Fruits", "damaged"), ""),
			"query":                 client.ask(t, http.MethodPost, queryTarget("Fruits"), "{}"),
			"saving if unchanged":   client.ask(t, http.MethodPut, documentTarget("Fruits", "damaged"), "1", "If-Match", `"x"`),
			"saving if there is no": client.ask(t, http.MethodPut, documentTarget("Fruits", "damaged"), "1", "If-None-Match", "*"),
		} {
			expectProblem(t, name, received, http.StatusInternalServerError, opendivdb.ErrUnreadable)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		replica, err := opendivdb.OpenReplica(opendivdb.Config{Path: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		running := prepare(t, nil)
		t.Cleanup(func() {
			if err := replica.Close(); err != nil {
				t.Error(err)
			}
		})
		running.server.database = replica.Database()
		running.start(t)
		client := running.client(t, http2)
		for method, headers := range map[string][]string{http.MethodPut: nil, http.MethodDelete: nil, "PUT ": {"If-None-Match", "*"}, " PUT": {"If-Match", `"x"`}} {
			received := client.ask(t, strings.TrimSpace(method), documentTarget("Fruits", "apple"), "1", headers...)
			expectProblem(t, method, received, http.StatusForbidden, opendivdb.ErrReadOnly)
		}
	})
}

// A client would take ErrClosed for its own end. Usually the database is closed after the server, but nobody has to do that.
func TestClosedDatabase(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		client := running.client(t, version)
		fruits := client.subscribe(t, subscribeTarget("Fruits"), "{}")
		fruits.expect(t, "complete 0:apple=1")
		if err := running.database.Close(); err != nil {
			t.Fatal(err)
		}
		for name, received := range map[string]answer{
			"reading":     client.ask(t, http.MethodGet, documentTarget("Fruits", "apple"), ""),
			"saving":      client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), "1"),
			"deleting":    client.ask(t, http.MethodDelete, documentTarget("Fruits", "apple"), ""),
			"collections": client.ask(t, http.MethodGet, protocol.CollectionsPath, ""),
			"query":       client.ask(t, http.MethodPost, queryTarget("Fruits"), "{}"),
			"subscribing": client.ask(t, http.MethodPost, subscribeTarget("Fruits"), "{}"),
		} {
			expectProblem(t, name, received, http.StatusServiceUnavailable, opendivdb.ErrUnavailable)
			if errors.Is(received.problem(t), opendivdb.ErrClosed) {
				t.Errorf("%s returned ErrClosed", name)
			}
		}
		fruits.expect(t, "unavailable")
		time.Sleep(time.Hour)
		synctest.Wait()
		// The server must not say it again and again.
		count := 0.0
		for _, line := range running.logged(t, "could not answer") {
			count += line["count"].(float64)
		}
		if count != 7 {
			t.Errorf("the log has %v errors, want one for each request", count)
		}
	})
}

func TestLargestDocument(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		const largest = 300_000
		running := started(t, func(config *Config) { config.MaxDocumentSize = largest })
		client := running.client(t, version)
		value := func(size int) string {
			start := `{"Number":1,"Text":"`
			return start + strings.Repeat("x", size-len(start)-2) + `"}`
		}
		saved := client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), value(largest)).document(t)
		if len(saved.Data) != largest {
			t.Errorf("saved %d bytes, want %d", len(saved.Data), largest)
		}
		received := client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), value(largest+1))
		expectProblem(t, "one byte more", received, http.StatusRequestEntityTooLarge, protocol.ErrTooLarge)
		running.expectData(t, "Fruits", "apple", string(saved.Data))

		running.write(t, "Fruits", "pear", map[string]any{"Number": 2})
		var query bytes.Buffer
		after := protocol.Query{
			Where:   &protocol.Filter{Field: "Number", Operator: opendivdb.Greater, Value: protocol.Value{Type: "integer", Text: "0"}},
			OrderBy: &protocol.Order{Field: "Number", Direction: opendivdb.Ascending},
			After:   &protocol.Start{ID: saved.ID, Data: saved.Data},
		}
		if err := protocol.Encode(&query, after); err != nil {
			t.Fatal(err)
		}
		if ids := client.ask(t, http.MethodPost, queryTarget("Fruits"), query.String()).documents(t); !slices.Equal(ids, []string{"pear"}) {
			t.Errorf("after the largest document come %q", ids)
		}
		received = client.ask(t, http.MethodPost, queryTarget("Fruits"), strings.Repeat(" ", largest+queryRoom+1))
		expectProblem(t, "a query that is too large", received, http.StatusRequestEntityTooLarge, protocol.ErrTooLarge)
	})
}

func TestDefaultLimitOfDocuments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		client := running.client(t, http2)
		largest := `"` + strings.Repeat("x", 16_777_216-2) + `"`
		if saved := client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), largest).document(t); string(saved.Data) != largest {
			t.Errorf("saved %d bytes", len(saved.Data))
		}
		received := client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), largest+" ")
		expectProblem(t, "one byte more", received, http.StatusRequestEntityTooLarge, protocol.ErrTooLarge)
	})
}

// Somebody who wants no limit sets the largest number.
func TestNoLimitOfDocuments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, func(config *Config) { config.MaxDocumentSize = math.MaxInt64 })
		client := running.client(t, http2)
		client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), "1").document(t)
		client.ask(t, http.MethodPost, queryTarget("Fruits"), "{}").documents(t)
	})
}

// A document with a name that JSON cannot hold must not look like an answer without problems.
func TestAnswerThatCannotBeSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := prepare(t, nil)
		running.server.routes["/test"] = map[string]route{http.MethodGet: {answer: func(exchange *exchange, _ names) error {
			return exchange.send(protocol.DocumentsAnswer{Documents: []protocol.Document{{ID: "a", Data: json.RawMessage("1")}, {ID: "\xff"}}})
		}}}
		running.start(t)
		expectProblem(t, "bad ID", running.client(t, http2).ask(t, http.MethodGet, "/test", ""), http.StatusBadRequest, opendivdb.ErrInvalidName)
	})
}
