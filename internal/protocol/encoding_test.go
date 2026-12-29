package protocol_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
)

// unusualData has everything that encoders like to write in another way.
const unusualData = "{\"z\":\"<b> & \u2028\u2029 \\u2028 \\u003c \\/\",\"a\":9007199254740993,\"M\":1.50E+3,\"z\":[1,{\"b\":null,\"a\":\"é\"}]}"

func encode(t testing.TB, message any) string {
	t.Helper()
	var line bytes.Buffer
	if err := protocol.Encode(&line, message); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return line.String()
}

func sendAndReceive(t testing.TB, sent, received any) {
	t.Helper()
	if err := protocol.Decode(strings.NewReader(encode(t, sent)), received); err != nil {
		t.Fatalf("Decode: %v", err)
	}
}

func TestEncodeKeepsData(t *testing.T) {
	limit := 5
	for name, data := range map[string]string{
		"unusual":           unusualData,
		"text":              "\"\u2028<\"",
		"null":              `null`,
		"invalid UTF-8":     "{\"Text\":\"\xff\"}",
		"escaped surrogate": `{"Text":"\ud800"}`,
	} {
		sent := protocol.DocumentOf(document("a", data))

		var received protocol.Document
		sendAndReceive(t, sent, &received)
		var list []protocol.Document
		sendAndReceive(t, []protocol.Document{sent, sent}, &list)
		var message protocol.Message
		sendAndReceive(t, protocol.Message{Changed: []protocol.Placed{{Position: 3, Document: sent}}}, &message)
		var query protocol.Query
		sendAndReceive(t, &protocol.Query{After: &protocol.Start{ID: sent.ID, Data: sent.Data}, Limit: &limit}, &query)

		for place, document := range map[string]protocol.Document{
			"document": received, "list": list[1], "message": message.Changed[0].Document,
		} {
			if !reflect.DeepEqual(document, sent) {
				t.Errorf("%s in %s: got %+v, want %+v", name, place, document, sent)
			}
		}
		if query.After.ID != sent.ID || !bytes.Equal(query.After.Data, sent.Data) {
			t.Errorf("%s in query: got %+v, want %+v", name, query.After, sent)
		}
	}
}

func TestEncodeWritesOneLine(t *testing.T) {
	line := encode(t, protocol.DocumentOf(document("a\nb", "{\n\t\"Text\": \"a b\"\n}")))
	want := `{"ID":"a\nb","Collection":"Messages","Updated_at":"2026-12-28T10:00:00.123456789Z","Data":{"Text":"a b"}}` + "\n"
	if line != want {
		t.Errorf("got  %s\nwant %s", line, want)
	}
}

func TestEncodeKeepsMessages(t *testing.T) {
	value, err := protocol.NewValue(5)
	if err != nil {
		t.Fatal(err)
	}
	number := json.RawMessage(`{"Number":1}`)
	zero, negative := 0, -1
	for _, sent := range []any{
		&protocol.Query{},
		&protocol.Query{
			Where:   &protocol.Filter{Field: "<é>\u2028", Operator: opendivdb.LessOrEqual, Value: value},
			OrderBy: &protocol.Order{Field: "", Direction: opendivdb.Descending},
			After:   &protocol.Start{ID: "a", Data: number},
			Limit:   &zero,
		},
		&protocol.Query{
			Where:   &protocol.Filter{Field: "Number", Operator: "~", Value: value},
			OrderBy: &protocol.Order{Field: "Number", Direction: "sideways"},
			Limit:   &negative,
		},
		&protocol.Message{},
		&protocol.Message{Complete: true},
		&protocol.Message{Removed: []string{"a", "<é>\u2028"}, Changed: []protocol.Placed{{Position: 0, Document: protocol.DocumentOf(document("a", string(number)))}}},
		&protocol.Message{Problem: &protocol.Problem{Code: "code", Message: "a \"text\""}},
		&protocol.Failure{Problem: protocol.Problem{Code: "code", Message: "text"}},
	} {
		received := reflect.New(reflect.TypeOf(sent).Elem()).Interface()
		sendAndReceive(t, sent, received)
		if !reflect.DeepEqual(received, sent) {
			t.Errorf("got %+v, want %+v", received, sent)
		}
	}
}

func TestEncodeFailure(t *testing.T) {
	line := encode(t, protocol.Failure{Problem: protocol.Problem{Code: "not_found", Message: "document not found: a/b"}})
	if want := `{"error":{"code":"not_found","message":"document not found: a/b"}}` + "\n"; line != want {
		t.Errorf("got %s, want %s", line, want)
	}
}

func TestEncodeRefusesTextsThatJSONWouldChange(t *testing.T) {
	const invalid = "a\xffb"
	misnamed := protocol.DocumentOf(document(invalid, `1`))
	inMisnamedCollection := protocol.DocumentOf(document("a", `1`))
	inMisnamedCollection.Collection = invalid
	filter := func(change func(filter *protocol.Filter)) protocol.Query {
		filter := protocol.Filter{Field: "Text", Operator: opendivdb.Equal, Value: protocol.Value{Type: "text", Text: "a"}}
		change(&filter)
		return protocol.Query{Where: &filter}
	}
	for name, test := range map[string]struct {
		message any
		want    error
	}{
		"document ID":     {misnamed, opendivdb.ErrInvalidName},
		"collection":      {inMisnamedCollection, opendivdb.ErrInvalidName},
		"in a list":       {[]protocol.Document{protocol.DocumentOf(document("a", `1`)), misnamed}, opendivdb.ErrInvalidName},
		"changed":         {protocol.Message{Changed: []protocol.Placed{{Document: misnamed}}}, opendivdb.ErrInvalidName},
		"removed":         {protocol.Message{Removed: []string{invalid}}, opendivdb.ErrInvalidName},
		"after":           {protocol.Query{After: &protocol.Start{ID: invalid}}, opendivdb.ErrInvalidName},
		"filter field":    {filter(func(filter *protocol.Filter) { filter.Field = invalid }), opendivdb.ErrInvalidFilter},
		"operator":        {filter(func(filter *protocol.Filter) { filter.Operator = invalid }), opendivdb.ErrInvalidFilter},
		"filter value":    {filter(func(filter *protocol.Filter) { filter.Value.Text = invalid }), opendivdb.ErrInvalidFilter},
		"order field":     {protocol.Query{OrderBy: &protocol.Order{Field: invalid}}, opendivdb.ErrInvalidFilter},
		"direction":       {&protocol.Query{OrderBy: &protocol.Order{Direction: invalid}}, opendivdb.ErrInvalidFilter},
		"order by itself": {protocol.Order{Field: invalid}, opendivdb.ErrInvalidFilter},
	} {
		var written bytes.Buffer
		if err := protocol.Encode(&written, test.message); !errors.Is(err, test.want) {
			t.Errorf("%s: Encode returned %v, want %v", name, err, test.want)
		}
		if written.Len() > 0 {
			t.Errorf("%s: Encode wrote %q", name, written.String())
		}
	}
}

type writingItself struct{ Name string }

func (writingItself) MarshalJSON() ([]byte, error) { return []byte(`"itself"`), nil }

type writingItselfByPointer struct{ Name string }

func (*writingItselfByPointer) MarshalJSON() ([]byte, error) { return []byte(`"itself"`), nil }

type writingText struct{ Name string }

func (writingText) MarshalText() ([]byte, error) { return []byte("itself"), nil }

// TestEncodeRefusesOtherTypes makes sure that nothing is sent that Decode would read as something else.
func TestEncodeRefusesOtherTypes(t *testing.T) {
	type embedding struct{ protocol.Problem }
	type hiding struct{ name string }
	type leavingOut struct {
		Name string `json:"-"`
	}
	type quoting struct {
		Number int `json:"number,string"`
	}
	type leavingOutZero struct {
		Number int `json:"number,omitzero"`
	}
	type withTwoOptions struct {
		Number int `json:"number,omitempty,string"`
	}
	for _, message := range []any{
		nil, map[string]protocol.Document{}, []byte("text"), []any{1}, embedding{}, hiding{name: "a"},
		opendivdb.CollectionState{Name: "a"}, 1.5, func() {},
		leavingOut{}, quoting{}, leavingOutZero{}, withTwoOptions{}, writingItself{}, &writingItself{}, writingItselfByPointer{},
		&writingItselfByPointer{}, writingText{},
	} {
		if err := protocol.Encode(io.Discard, message); err == nil {
			t.Errorf("Encode accepted %T", message)
		}
	}
}

func TestEncodeRefusesBrokenData(t *testing.T) {
	const secret = "secret"
	err := protocol.Encode(io.Discard, protocol.DocumentOf(document("a", `{"Text":"`+secret+`"`)))
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Errorf("Encode returned %v, want an error without the data", err)
	}
}

func TestEncodeChecksDocumentInAfter(t *testing.T) {
	broken := protocol.Start{ID: "a", Data: json.RawMessage(`{"Text":"secret"`)}
	err := protocol.Encode(io.Discard, protocol.Query{After: &broken})
	if !errors.Is(err, opendivdb.ErrInvalidFilter) || strings.Contains(err.Error(), "secret") {
		t.Errorf("broken data: Encode returned %v, want ErrInvalidFilter without the data", err)
	}
	// The server refuses a document without data, because it has no field to sort by.
	var received protocol.Query
	sendAndReceive(t, protocol.Query{After: &protocol.Start{ID: "a"}}, &received)
	if received.After == nil || received.After.ID != "a" || string(received.After.Data) != "null" {
		t.Errorf("no data: got %+v", received.After)
	}
}

func TestEncodeReturnsErrorOfWriter(t *testing.T) {
	reader, writer := io.Pipe()
	reader.Close()
	if err := protocol.Encode(writer, protocol.Message{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("Encode returned %v, want io.ErrClosedPipe", err)
	}
}

func TestDecodeReadsStream(t *testing.T) {
	var stream strings.Builder
	want := []string{"a", strings.Repeat("long", 5000), "c"}
	for _, id := range want {
		stream.WriteString(encode(t, protocol.Message{Removed: []string{id}}))
	}
	for name, change := range map[string]func(io.Reader) io.Reader{
		"all at once":  func(reader io.Reader) io.Reader { return reader },
		"byte by byte": iotest.OneByteReader,
	} {
		for _, size := range []int{16, 1 << 20} {
			reader := bufio.NewReaderSize(change(strings.NewReader(stream.String())), size)
			for _, id := range want {
				var message protocol.Message
				if err := protocol.Decode(reader, &message); err != nil || len(message.Removed) != 1 || message.Removed[0] != id {
					t.Fatalf("%s: Decode returned %v and %.20v, want %.20q", name, err, message, id)
				}
			}
			if err := protocol.Decode(reader, new(protocol.Message)); err != io.EOF {
				t.Errorf("%s: Decode returned %v at the end, want io.EOF", name, err)
			}
		}
	}
}

func TestDecodeRefusesBrokenMessages(t *testing.T) {
	for _, line := range []string{"\n", "{", `{"removed":["a"`, `{"removed":5}`, `{} {}`, "text", `{"changed":[{"position":1e99}]}`} {
		if err := protocol.Decode(strings.NewReader(line), new(protocol.Message)); !errors.Is(err, protocol.ErrInvalidMessage) {
			t.Errorf("%q: Decode returned %v, want ErrInvalidMessage", line, err)
		}
	}
}

func TestDecodeReturnsErrorOfReader(t *testing.T) {
	broken := errors.New("connection is broken")
	for name, decode := range map[string]func(io.Reader, any) error{"Decode": protocol.Decode, "DecodeRequest": protocol.DecodeRequest} {
		reader := io.MultiReader(strings.NewReader(`{}`), iotest.ErrReader(broken))
		if err := decode(reader, new(protocol.Query)); !errors.Is(err, broken) || errors.Is(err, protocol.ErrInvalidMessage) {
			t.Errorf("%s returned %v, want only the error of the reader", name, err)
		}
	}
}

func TestDecodeIgnoresUnknownFields(t *testing.T) {
	line := `{"later":1,"removed":["a"],"changed":[{"position":0,"later":1,"document":{"ID":"b","later":1,"Data":{"later":1}}}]}`
	var message protocol.Message
	if err := protocol.Decode(strings.NewReader(line), &message); err != nil || len(message.Removed) != 1 || message.Changed[0].Document.ID != "b" {
		t.Errorf("Decode returned %v and %+v", err, message)
	}
}

func TestDecodeRequest(t *testing.T) {
	limit := 5
	sent := protocol.Query{
		Where:   &protocol.Filter{Field: "Number", Operator: opendivdb.Less, Value: protocol.Value{Type: "integer", Text: "5"}},
		OrderBy: &protocol.Order{Field: "Number", Direction: opendivdb.Ascending},
		After:   &protocol.Start{ID: "a", Data: json.RawMessage(unusualData)},
		Limit:   &limit,
	}
	var received protocol.Query
	if err := protocol.DecodeRequest(strings.NewReader(encode(t, sent)), &received); err != nil || !reflect.DeepEqual(received, sent) {
		t.Errorf("DecodeRequest returned %v and %+v, want %+v", err, received, sent)
	}
	received = protocol.Query{}
	if err := protocol.DecodeRequest(strings.NewReader("{\n\t\"limit\": 5\n}\n\n"), &received); err != nil || received.Limit == nil || *received.Limit != 5 {
		t.Errorf("several lines: DecodeRequest returned %v and %+v", err, received)
	}
}

func TestDecodeRequestRefuses(t *testing.T) {
	for name, body := range map[string]string{
		"unknown field":            `{"limit":5,"skip":5}`,
		"unknown field in filter":  `{"where":{"field":"a","operator":"==","value":{"type":"text","text":"a"},"ignore_case":true}}`,
		"unknown field in value":   `{"where":{"field":"a","operator":"==","value":{"type":"text","text":"a","ignore_case":true}}}`,
		"unknown field in order":   `{"order_by":{"field":"a","direction":"ascending","nulls":"last"}}`,
		"unknown field in after":   `{"after":{"ID":"a","Data":1,"Version":1}}`,
		"nothing":                  "",
		"only a line break":        "\n",
		"broken":                   `{"limit":5`,
		"another type":             `{"limit":"5"}`,
		"a second query":           "{}\n{\"limit\":5}",
		"something else behind it": `{}x`,
	} {
		if err := protocol.DecodeRequest(strings.NewReader(body), new(protocol.Query)); !errors.Is(err, protocol.ErrInvalidMessage) {
			t.Errorf("%s: DecodeRequest returned %v, want ErrInvalidMessage", name, err)
		}
	}
}

func FuzzEncodeKeepsData(f *testing.F) {
	f.Add([]byte(unusualData))
	f.Fuzz(func(t *testing.T, content []byte) {
		var data bytes.Buffer
		// Data is always compact, and the message around it needs some of the depth that the decoder allows.
		if json.Compact(&data, content) != nil || bytes.Count(content, []byte("["))+bytes.Count(content, []byte("{")) > 9000 {
			t.Skip()
		}
		var received protocol.Document
		sendAndReceive(t, protocol.DocumentOf(document("a", data.String())), &received)
		if !bytes.Equal(received.Data, data.Bytes()) {
			t.Errorf("%q became %q", data.Bytes(), received.Data)
		}
	})
}
