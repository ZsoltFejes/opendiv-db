package protocol_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

func TestCollectionsAnswer(t *testing.T) {
	for name, test := range map[string]struct {
		state opendivdb.CollectionState
		line  string
		err   error
	}{
		"ordinary": {
			opendivdb.CollectionState{Name: "Größen <&>"},
			`{"name":"Größen \u003c\u0026\u003e"}`, nil,
		},
		"unavailable": {
			opendivdb.CollectionState{Name: "Fruits", Err: fmt.Errorf("%w: Fruits: no permission", opendivdb.ErrUnavailable)},
			`{"name":"Fruits","error":{"code":"unavailable","message":"collection is not available: Fruits: no permission"}}`,
			opendivdb.ErrUnavailable,
		},
		"not UTF-8": {
			opendivdb.CollectionState{Name: "Fr\xffuits"},
			`{"name":"Fr` + "\ufffd" + `uits","error":{"code":"invalid_name","message":"invalid name: collection \"Fr\\xffuits\" is not valid UTF-8"}}`,
			opendivdb.ErrInvalidName,
		},
		"not UTF-8 and unavailable": {
			opendivdb.CollectionState{Name: "\xff", Err: opendivdb.ErrUnavailable},
			`{"name":"` + "\ufffd" + `","error":{"code":"invalid_name","message":"invalid name: collection \"\\xff\" is not valid UTF-8"}}`,
			opendivdb.ErrInvalidName,
		},
	} {
		sent := protocol.CollectionsAnswer{Collections: []protocol.Collection{protocol.CollectionOf(test.state)}}
		var line bytes.Buffer
		if err := protocol.Encode(&line, sent); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if want := `{"collections":[` + test.line + "]}\n"; line.String() != want {
			t.Errorf("%s: sent %s, want %s", name, line.String(), want)
		}
		var received protocol.CollectionsAnswer
		if err := protocol.Decode(&line, &received); err != nil || len(received.Collections) != 1 {
			t.Errorf("%s: received %+v, %v", name, received, err)
			continue
		}
		problem := received.Collections[0].Problem
		if test.err == nil && problem != nil || test.err != nil && (problem == nil || !errors.Is(problem.Err(), test.err)) {
			t.Errorf("%s: received the problem %+v, want %v", name, problem, test.err)
		}
	}
}

// A client must be able to tell an empty list from an answer that has none.
func TestEmptyListsAreSent(t *testing.T) {
	for want, message := range map[string]any{
		`{"collections":[]}` + "\n": protocol.CollectionsAnswer{},
		`{"documents":[]}` + "\n":   protocol.DocumentsAnswer{},
	} {
		var line bytes.Buffer
		if err := protocol.Encode(&line, message); err != nil || line.String() != want {
			t.Errorf("sent %q, %v, want %q", line.String(), err, want)
		}
	}
}

func TestTagOf(t *testing.T) {
	sent := document("a", `{"Number":1}`)
	if tag, want := protocol.TagOf(sent), `"`+protocol.VersionOf(sent)+`"`; tag != want {
		t.Errorf("the tag is %s, want %s", tag, want)
	}
}
