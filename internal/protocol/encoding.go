package protocol

import (
	"bufio"
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// Encode writes message as JSON on one line, with a line break at the end. The data of documents stays as it is, byte by
// byte, if it is compact, as the database returns it. Nothing is written if message cannot be encoded.
//
// JSON cannot hold texts that are not valid UTF-8. Encode returns ErrInvalidFilter if there is one in a Filter or an
// Order, and ErrInvalidName if it is anywhere else, because all other texts in messages are names or come from ProblemOf.
//
// A message consists of structs with exported fields, pointers, slices, strings, integers, bools, times and
// json.RawMessage. The only option in the tag of a field is omitempty. Encode returns an error for anything else.
func Encode(writer io.Writer, message any) error {
	var line bytes.Buffer
	if err := appendValue(&line, reflect.ValueOf(message)); err != nil {
		return fmt.Errorf("encoding message: %w", err)
	}
	line.WriteByte('\n')
	if _, err := writer.Write(line.Bytes()); err != nil {
		return fmt.Errorf("sending message: %w", err)
	}
	return nil
}

// Decode is for clients. It reads one message, which ends with a line break or with the end of reader, into message, which
// must be a pointer to an empty one. It returns io.EOF if there is no message any more, and ErrInvalidMessage for a line
// that is not one. It ignores fields that message does not have.
//
// To read several messages from one stream, give the same *bufio.Reader to each call: Decode then takes nothing from it
// that comes after the line. From any other reader, it may read more than the message, and what it read too much is lost.
//
// The whole line is held in memory, so the caller has to limit how much a reader returns if it does not trust the sender.
func Decode(reader io.Reader, message any) error {
	stream, buffered := reader.(*bufio.Reader)
	if !buffered {
		stream = bufio.NewReader(reader)
	}
	line, err := stream.ReadBytes('\n')
	if err == io.EOF && len(line) == 0 {
		return io.EOF
	}
	if err != nil && err != io.EOF {
		return fmt.Errorf("receiving message: %w", err)
	}
	if err := json.Unmarshal(line, message); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidMessage, err)
	}
	return nil
}

// DecodeRequest is for the server. It reads the body of a request, which is one message, into message, which must be a
// pointer to an empty one. It returns ErrInvalidMessage if there is anything else in the body or nothing at all, and also
// for a field that message does not have at any depth: a newer client expects it to change the answer.
//
// The whole body is held in memory, so the caller has to limit how much reader returns.
func DecodeRequest(reader io.Reader, message any) error {
	body, err := io.ReadAll(reader)
	if err != nil {
		return fmt.Errorf("receiving message: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(message); err == io.EOF {
		return fmt.Errorf("%w: the body is empty", ErrInvalidMessage)
	} else if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidMessage, err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("%w: there is something after its end", ErrInvalidMessage)
	}
	return nil
}

// checker is a part of a message that can be wrong in a way that only the part itself knows.
type checker interface {
	check() error
}

// appendValue is used instead of json.Marshal, which writes some characters of a json.RawMessage in another way, and
// replaces bytes that are not valid UTF-8 without an error.
func appendValue(line *bytes.Buffer, value reflect.Value) error {
	if !value.IsValid() {
		return errors.New("there is no message")
	}
	switch value.Type() {
	case reflect.TypeFor[json.RawMessage]():
		return appendData(line, value.Bytes())
	case reflect.TypeFor[time.Time]():
		return appendJSON(line, value)
	}
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return appendJSON(line, value)
		}
		return appendValue(line, value.Elem())
	}
	if hasOwnEncoding(value.Type()) {
		return unsupported(value.Type())
	}
	switch value.Kind() {
	case reflect.Struct:
		return appendStruct(line, value)
	case reflect.Slice:
		return appendList(line, value)
	case reflect.String:
		if !utf8.ValidString(value.String()) {
			return fmt.Errorf("%w: %q is not valid UTF-8", opendivdb.ErrInvalidName, value.String())
		}
		return appendJSON(line, value)
	case reflect.Bool, reflect.Int, reflect.Int64:
		return appendJSON(line, value)
	}
	return unsupported(value.Type())
}

// hasOwnEncoding also finds methods that only a pointer to the type has, because encoding/json calls them in some places.
func hasOwnEncoding(kind reflect.Type) bool {
	pointer := reflect.PointerTo(kind)
	return pointer.Implements(reflect.TypeFor[json.Marshaler]()) || pointer.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}

func unsupported(kind reflect.Type) error {
	return fmt.Errorf("type %s cannot be part of a message", kind)
}

func appendStruct(line *bytes.Buffer, value reflect.Value) error {
	if part, found := reflect.TypeAssert[checker](value); found {
		if err := part.check(); err != nil {
			return err
		}
	}
	line.WriteByte('{')
	separate := false
	for index := range value.NumField() {
		field, content := value.Type().Field(index), value.Field(index)
		if !field.IsExported() || field.Anonymous {
			return unsupported(value.Type())
		}
		name, options, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "-" || options != "" && options != "omitempty" {
			return unsupported(value.Type())
		}
		if name == "" {
			name = field.Name
		}
		if options == "omitempty" && isEmpty(content) {
			continue
		}
		if separate {
			line.WriteByte(',')
		}
		separate = true
		fmt.Fprintf(line, "%q:", name)
		if err := appendValue(line, content); err != nil {
			return err
		}
	}
	line.WriteByte('}')
	return nil
}

// isEmpty follows the rules of encoding/json for omitempty.
func isEmpty(value reflect.Value) bool {
	switch value.Kind() {
	case reflect.Slice, reflect.String:
		return value.Len() == 0
	case reflect.Struct:
		return false
	}
	return value.IsZero()
}

func appendList(line *bytes.Buffer, list reflect.Value) error {
	// encoding/json reads bytes from a text and not from a list.
	if list.Type().Elem().Kind() == reflect.Uint8 {
		return unsupported(list.Type())
	}
	line.WriteByte('[')
	for index := range list.Len() {
		if index > 0 {
			line.WriteByte(',')
		}
		if err := appendValue(line, list.Index(index)); err != nil {
			return err
		}
	}
	line.WriteByte(']')
	return nil
}

// appendData removes only spaces and line breaks between the values, which compact data does not have.
func appendData(line *bytes.Buffer, data []byte) error {
	if len(data) == 0 {
		line.WriteString("null")
		return nil
	}
	if err := json.Compact(line, data); err != nil {
		return fmt.Errorf("data of a document: %w", err)
	}
	return nil
}

func appendJSON(line *bytes.Buffer, value reflect.Value) error {
	content, err := json.Marshal(value.Interface())
	if err != nil {
		return err
	}
	line.Write(content)
	return nil
}
