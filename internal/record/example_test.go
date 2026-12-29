package record_test

import (
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// The example in the documentation is a data file with one document. The format has changed if this fails.
func TestExampleInDocs(t *testing.T) {
	header := record.Header{Kind: record.DataFile, Number: 1}
	copy(header.Salt[:], "a salt is random in a real file.")
	copy(header.Collection[:], "and so is its ID")
	file, err := header.Encode(encryption.Plain{})
	if err != nil {
		t.Fatal(err)
	}
	codec, err := record.NewCodec(header, encryption.Plain{})
	if err != nil {
		t.Fatal(err)
	}
	file, err = codec.Append(file, int64(len(file)), record.Record{
		Kind: record.Document, Number: 2, Proven: 1, ID: "apple",
		Time: time.Date(2026, 12, 29, 8, 30, 0, 500, time.UTC), Body: []byte(`{"Price":3}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	docs, err := os.ReadFile("../../docs/storage.md")
	if err != nil {
		t.Fatal(err)
	}
	if example := hex.Dump(file); !strings.Contains(string(docs), example) {
		t.Errorf("docs/storage.md does not have this example:\n%s", example)
	}
}
