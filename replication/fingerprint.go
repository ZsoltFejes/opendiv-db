package replication

import (
	"crypto/sha256"
	"encoding/binary"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// fingerprint tells two versions of a document in a collection apart. It is the same on both sides after a document was
// copied, because a backup stores the data byte for byte.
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
	hash.Write(document.Data)
	return [sha256.Size]byte(hash.Sum(nil))
}
