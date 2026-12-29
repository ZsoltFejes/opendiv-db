package protocol_test

import (
	"encoding/json"
	"reflect"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// A struct of the package in a message would send whatever is added to it later, which older servers refuse.
func TestMessagesHaveNoStructOfThePackage(t *testing.T) {
	ofPackage := reflect.TypeFor[opendivdb.Document]().PkgPath()
	var check func(path string, kind reflect.Type)
	check = func(path string, kind reflect.Type) {
		switch kind.Kind() {
		case reflect.Pointer, reflect.Slice:
			check(path, kind.Elem())
		case reflect.Struct:
			if kind.PkgPath() == ofPackage {
				t.Errorf("%s is a %s", path, kind)
			}
			for index := range kind.NumField() {
				if field := kind.Field(index); field.IsExported() {
					check(path+"."+field.Name, field.Type)
				}
			}
		}
	}
	for _, message := range []any{protocol.Query{}, protocol.Document{}, protocol.DocumentsAnswer{}, protocol.CollectionsAnswer{}, protocol.Message{}, protocol.Failure{}} {
		check(reflect.TypeOf(message).Name(), reflect.TypeOf(message))
	}
}

func TestDocumentIsRestored(t *testing.T) {
	before := document("a", unusualData)
	var received protocol.Document
	sendAndReceive(t, protocol.DocumentOf(before), &received)
	if after := received.Restore(); !reflect.DeepEqual(after, before) {
		t.Errorf("got %+v, want %+v", after, before)
	}
}

func TestDocumentsAnswer(t *testing.T) {
	line := encode(t, protocol.DocumentsAnswerOf([]opendivdb.Document{document("a", `1`), document("b", `{"Text":"<"}`)}))
	want := `{"documents":[{"ID":"a","Collection":"Messages","Updated_at":"2026-12-28T10:00:00.123456789Z","Data":1},` +
		`{"ID":"b","Collection":"Messages","Updated_at":"2026-12-28T10:00:00.123456789Z","Data":{"Text":"<"}}]}` + "\n"
	if line != want {
		t.Errorf("got  %s\nwant %s", line, want)
	}
	documents := []opendivdb.Document{document("a", `1`), document("b", `2`)}
	if restored := protocol.DocumentsAnswerOf(documents).Restore(); !reflect.DeepEqual(restored, documents) {
		t.Errorf("got %+v, want %+v", restored, documents)
	}
	if restored := protocol.DocumentsAnswerOf(nil).Restore(); restored == nil || len(restored) != 0 {
		t.Errorf("an empty answer became %#v", restored)
	}
}

// Everything else in the document to start after would only be something that an older server could refuse.
func TestStartHasOnlyWhatIsNeeded(t *testing.T) {
	line := encode(t, protocol.Query{After: &protocol.Start{ID: "a", Data: json.RawMessage(`{"Number":1}`)}})
	if want := `{"after":{"ID":"a","Data":{"Number":1}}}` + "\n"; line != want {
		t.Errorf("got  %s\nwant %s", line, want)
	}
}
