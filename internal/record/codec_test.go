package record_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

var testTime = time.Date(2026, 12, 28, 1, 2, 3, 456, time.UTC)

func newCodec(t testing.TB, header record.Header, keys record.Keys) *record.Codec {
	t.Helper()
	codec, err := record.NewCodec(header, keys)
	if err != nil {
		t.Fatal(err)
	}
	return codec
}

func encode(t testing.TB, codec *record.Codec, position int64, r record.Record) []byte {
	t.Helper()
	encoded, err := codec.Append(nil, position, r)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func document(id, data string) record.Record {
	return record.Record{Kind: record.Document, Number: 300, Proven: 299, ID: id, Time: testTime, Body: []byte(data)}
}

func testRecords() map[string]record.Record {
	return map[string]record.Record{
		"document":    document("apple", `{"Name":"Apple"}`),
		"before 1970": {Kind: record.Document, Number: 1, ID: "old", Time: time.Date(1900, 1, 1, 0, 0, 0, 999_999_999, time.UTC), Body: []byte("1")},
		"unusual ID":  document("\x00/🍎\n", `"\u0000"`),
		"large":       document("large", strings.Repeat("0123456789", 500_000)),
		"longest ID":  document(strings.Repeat("a", 1024), `1`),
		"deletion":    {Kind: record.Deletion, Number: 1 << 62, Proven: 1<<62 - 1, ID: "apple", Time: testTime},
		"unreadable":  {Kind: record.Unreadable, Number: 5, ID: "apple"},
		"list":        {Kind: record.List, Number: 6, Body: []byte(`[]`)},
		"replaced":    {Kind: record.Replaced, Number: 7, Body: []byte(`{}`)},
		"start":       {Kind: record.Start, Number: 0, Body: []byte(`{}`)},
		"closed":      {Kind: record.Closed, Number: 8, Proven: 7},
	}
}

func headSize(t testing.TB, encoded []byte) int64 {
	t.Helper()
	size, valid := record.HeadSize(encoded)
	if !valid {
		t.Fatal("there is no record")
	}
	return size
}

func TestRecordComesBack(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		codec := newCodec(t, record.NewHeader(record.DataFile, 7, testCollection), keys)
		for name, want := range testRecords() {
			encoded := encode(t, codec, 4711, want)
			got, err := codec.Decode(append(encoded, "what follows"...), 4711)
			if err != nil {
				t.Errorf("%s: %v", name, err)
				continue
			}
			if !reflect.DeepEqual(got, record.Stored{Record: want, Position: 4711, Length: int64(len(encoded))}) {
				t.Errorf("%s came back as %.300v", name, got)
			}
			head, err := codec.DecodeHead(encoded[:headSize(t, encoded)], 4711, int64(len(encoded)))
			want.Body = nil
			if err != nil || !reflect.DeepEqual(head, record.Stored{Record: want, Position: 4711, Length: int64(len(encoded))}) {
				t.Errorf("the head of %s came back as %.300v, %v", name, head, err)
			}
		}
	})
}

func TestEveryChangedByteIsNoticed(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		codec := newCodec(t, record.NewHeader(record.DataFile, 7, testCollection), keys)
		want := document("apple", `{"Name":"Apple"}`)
		encoded := encode(t, codec, 100, want)
		stored, err := codec.DecodeHead(encoded, 100, int64(len(encoded)))
		if err != nil {
			t.Fatal(err)
		}
		bodyLength := int(binary.LittleEndian.Uint32(encoded[8:]))
		for place := range encoded {
			damaged := bytes.Clone(encoded)
			damaged[place] ^= 0x04
			got, err := codec.Decode(damaged, 100)
			inBody := place >= len(encoded)-bodyLength
			if inBody && (!errors.Is(err, record.ErrBodyDamaged) || !reflect.DeepEqual(got, stored)) {
				t.Errorf("with byte %d of the body changed, Decode returned %v, %v, want the head and ErrBodyDamaged", place, got, err)
			}
			if !inBody && (!errors.Is(err, record.ErrDamaged) || errors.Is(err, record.ErrBodyDamaged)) {
				t.Errorf("with byte %d changed, Decode returned %v, want ErrDamaged", place, err)
			}
		}
		for length := range encoded {
			if _, err := codec.Decode(encoded[:length], 100); !errors.Is(err, record.ErrDamaged) {
				t.Errorf("with %d bytes, Decode returned %v, want ErrDamaged", length, err)
			}
		}
	})
}

func TestRecordBelongsToItsPlace(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		header := record.NewHeader(record.DataFile, 7, testCollection)
		encoded := encode(t, newCodec(t, header, keys), 100, document("apple", "1"))
		otherNumber, otherKind, otherCollection := header, header, header
		otherCollection.Collection[15]++
		otherNumber.Number, otherKind.Kind = 8, record.Journal
		for name, test := range map[string]struct {
			header   record.Header
			position int64
		}{
			"another position":     {header, 101},
			"another file":         {otherNumber, 100},
			"another kind of file": {otherKind, 100},
			"another collection":   {otherCollection, 100},
		} {
			if _, err := newCodec(t, test.header, keys).Decode(encoded, test.position); !errors.Is(err, record.ErrDamaged) {
				t.Errorf("%s: Decode returned %v, want ErrDamaged", name, err)
			}
		}
	})
}

// frame wraps a head that Append would not write.
func frame(header record.Header, position uint64, head []byte) []byte {
	lengths := binary.LittleEndian.AppendUint32(nil, uint32(len(head)))
	lengths = binary.LittleEndian.AppendUint32(lengths, 0)
	sum := binary.LittleEndian.AppendUint64([]byte{byte(header.Kind)}, header.Number)
	sum = binary.LittleEndian.AppendUint64(sum, position)
	sum = append(sum, header.Collection[:]...)
	sum = append(append(sum, lengths...), head...)
	content := append([]byte("\xffODR"), lengths...)
	content = binary.LittleEndian.AppendUint32(content, crc32.Checksum(sum, crc32.MakeTable(crc32.Castagnoli)))
	return append(content, head...)
}

func TestHeads(t *testing.T) {
	header := record.NewHeader(record.DataFile, 7, testCollection)
	codec := newCodec(t, header, encryption.Plain{})
	for name, test := range map[string]struct {
		head string
		want error
	}{
		"complete":                            {"\x01\x01\x02\x02\x01\x05\x04\x01a", nil},
		"unknown field":                       {"\x01\x01\x02\x02\x01\x05\x04\x01a\xc8\x03abc", record.ErrNewerVersion},
		"unknown kind":                        {"\x01\x01\x63\x02\x01\x05\x04\x01a", record.ErrNewerVersion},
		"field twice":                         {"\x01\x01\x02\x02\x01\x05\x02\x01\x05", record.ErrDamaged},
		"wrong order":                         {"\x02\x01\x05\x01\x01\x02", record.ErrDamaged},
		"longer than the head":                {"\x01\x01\x02\x02\x01\x05\x04\x05a", record.ErrDamaged},
		"no kind":                             {"\x02\x01\x05", record.ErrDamaged},
		"nothing":                             {"", record.ErrDamaged},
		"number of two bytes for a small one": {"\x01\x01\x02\x02\x02\x85\x00", record.ErrDamaged},
	} {
		got, err := codec.Decode(frame(header, 100, []byte(test.head)), 100)
		if !errors.Is(err, test.want) || test.want == nil && err != nil {
			t.Errorf("%s: Decode returned %v, %v, want %v", name, got, err, test.want)
		}
		if errors.Is(err, record.ErrNewerVersion) && errors.Is(err, record.ErrDamaged) {
			t.Errorf("%s: a newer version looks like damage", name)
		}
	}
}

// A damaged length must not make the program reserve memory for it.
func TestLengthsReserveNoMemory(t *testing.T) {
	header := record.NewHeader(record.DataFile, 7, testCollection)
	codec := newCodec(t, header, encryption.Plain{})
	content := encode(t, codec, 0, document("apple", "1"))
	for _, place := range []int{4, 8} {
		damaged := bytes.Clone(content)
		binary.LittleEndian.PutUint32(damaged[place:], 0xfffffff0)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := codec.Decode(damaged, 0)
		runtime.ReadMemStats(&after)
		if reserved := after.TotalAlloc - before.TotalAlloc; !errors.Is(err, record.ErrDamaged) || reserved > 1<<20 {
			t.Errorf("length at %d: Decode returned %v and reserved %d bytes", place, err, reserved)
		}
	}
}

func TestTooLarge(t *testing.T) {
	codec := newCodec(t, record.NewHeader(record.DataFile, 7, testCollection), encryption.Plain{})
	if _, err := codec.Append(nil, 0, document("apple", string(make([]byte, record.LargestBody+1)))); err == nil {
		t.Error("Append accepted a body that is too large")
	}
}

type found struct {
	id  string
	err error
}

func search(codec *record.Codec, content []byte, position int64) []found {
	var all []found
	for stored, err := range codec.Search(content, position) {
		all = append(all, found{stored.ID, err})
	}
	return all
}

func TestSearchGoesOnAfterDamage(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		codec := newCodec(t, record.NewHeader(record.DataFile, 7, testCollection), keys)
		content := []byte("something else")
		var starts []int
		for _, id := range []string{"first", "damaged", "body", "last"} {
			starts = append(starts, len(content))
			content = append(content, encode(t, codec, 50+int64(len(content)), document(id, `"some text"`))...)
		}
		content[starts[1]+20] ^= 1
		content[starts[3]-1] ^= 1
		got := search(codec, content, 50)
		want := []found{{"first", nil}, {"body", record.ErrBodyDamaged}, {"last", nil}}
		if len(got) != len(want) {
			t.Fatalf("Search found %v, want %v", got, want)
		}
		for index := range want {
			if got[index].id != want[index].id || !errors.Is(got[index].err, want[index].err) {
				t.Errorf("Search found %v, want %v", got, want)
			}
		}
	})
}

// The ID and the data of documents contain a complete record as far as they can.
func TestIDWithBytesOfARecord(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		codec := newCodec(t, record.NewHeader(record.DataFile, 7, testCollection), keys)
		hidden := encode(t, codec, 0, document("hidden", "1"))
		disguised := document(strings.ToValidUTF8(string(hidden), ""), strings.ToValidUTF8(string(hidden), ""))
		first := encode(t, codec, 0, disguised)
		content := append(first, encode(t, codec, int64(len(first)), document("last", "1"))...)
		content[17] ^= 1
		if got := search(codec, content, 0); len(got) != 1 || got[0].id != "last" {
			t.Errorf("Search found %v, want only the last document", got)
		}
	})
}

func FuzzDecode(f *testing.F) {
	header := record.Header{Kind: record.DataFile, Number: 7}
	codec := newCodec(f, header, encryption.Plain{})
	for _, r := range testRecords() {
		if len(r.Body) < 1000 {
			f.Add(encode(f, codec, 100, r))
		}
	}
	f.Fuzz(func(t *testing.T, content []byte) {
		stored, err := codec.Decode(content, 100)
		if err == nil {
			if encoded := encode(t, codec, 100, stored.Record); !bytes.Equal(encoded, content[:stored.Length]) {
				t.Errorf("%x was accepted and is encoded as %x", content, encoded)
			}
		}
		// The fuzzer cannot guess checksums, so the head is also tried with the right one.
		stored, err = codec.Decode(frame(header, 100, content), 100)
		if err == nil {
			if encoded := encode(t, codec, 100, stored.Record); !bytes.Equal(encoded, frame(header, 100, content)) {
				t.Errorf("the head %x was accepted and is encoded as %x", content, encoded)
			}
		}
		for range codec.Search(content, 100) {
		}
	})
}

func BenchmarkAppend(b *testing.B) {
	for name, keys := range map[string]record.Keys{"plain": encryption.Plain{}, "encrypted": newKeys(b, testKey)} {
		b.Run(name, func(b *testing.B) {
			codec := newCodec(b, record.NewHeader(record.DataFile, 7, testCollection), keys)
			r := document("0b2f1c2e-1111-4222-8333-444455556666", strings.Repeat("x", 1000))
			var buffer []byte
			b.ReportAllocs()
			for b.Loop() {
				buffer, _ = codec.Append(buffer[:0], 100, r)
			}
		})
	}
}
