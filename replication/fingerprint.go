package replication

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// fingerprint tells two versions of a document in a collection apart. It is the same on both sides after a document was
// copied, although storing can write the same data in another way.
func fingerprint(document opendivdb.Document) [sha256.Size]byte {
	hash := sha256.New()
	writeNumber := func(number int64) {
		var encoded [8]byte
		binary.BigEndian.PutUint64(encoded[:], uint64(number))
		hash.Write(encoded[:])
	}
	writeNumber(int64(len(document.ID))) // Otherwise the end of the ID could belong to what follows.
	hash.Write([]byte(document.ID))
	writeNumber(document.UpdatedAt.Unix())
	writeNumber(int64(document.UpdatedAt.Nanosecond()))
	// This is how the data is written to a file. It cannot fail, because the data of a document from a database is valid JSON.
	data, _ := json.Marshal(document.Data)
	hash.Write(data)
	return [sha256.Size]byte(hash.Sum(nil))
}
