// Package names compares names of collections and documents the way disks do.
package names

import (
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// Key returns the same key for names that a disk may store in the same file, because they differ only in letter case or in how
// Unicode builds the letters. Whatever is kept per document or collection must be found by this key. Names that share a key
// without sharing a file do no harm, because the names themselves are compared where it matters.
func Key(name string) string {
	// ToUpper is needed because folding alone keeps the two cases of Cherokee letters apart. It also replaces bytes that are
	// not valid UTF-8, as JSON does with the ID in the file.
	return norm.NFD.String(cases.Fold().String(strings.ToUpper(norm.NFD.String(name))))
}
