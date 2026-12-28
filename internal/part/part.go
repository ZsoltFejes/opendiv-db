// Package part divides documents by the hash of their IDs.
package part

import (
	"crypto/sha256"
	"encoding/binary"
)

// MaxDepth is the depth of a part that has only one hash.
const MaxDepth = 64

// Hash returns the first 8 bytes of the SHA-256 hash of an ID as a number.
func Hash(id string) uint64 {
	hash := sha256.Sum256([]byte(id))
	return binary.BigEndian.Uint64(hash[:])
}

// Part has all hashes whose first Depth bits are Prefix. The zero value has every hash.
type Part struct {
	Depth  int
	Prefix uint64
}

// Covers reports whether a hash is in the part.
func (p Part) Covers(hash uint64) bool {
	return hash>>(64-p.Depth) == p.Prefix
}

// Halves divides the part by the next bit. It must not be called for MaxDepth.
func (p Part) Halves() (first, second Part) {
	return Part{Depth: p.Depth + 1, Prefix: p.Prefix * 2}, Part{Depth: p.Depth + 1, Prefix: p.Prefix*2 + 1}
}

// Range returns the lowest and the highest hash of the part.
func (p Part) Range() (first, last uint64) {
	first = p.Prefix << (64 - p.Depth)
	return first, first + (1<<(64-p.Depth) - 1)
}
