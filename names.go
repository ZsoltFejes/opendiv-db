package opendivdb

import (
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// nameKey returns the same key for names that a disk may store in the same file, because they differ only in letter case
// or in how Unicode builds the letters. Whatever is kept per document or collection must be found by this key. Names that
// share a key without sharing a file do no harm, because the names themselves are compared where it matters.
func nameKey(name string) string {
	// ToUpper is needed because folding alone keeps the two cases of Cherokee letters apart. It also replaces bytes that
	// are not valid UTF-8, as JSON does with the ID in the file.
	return norm.NFD.String(cases.Fold().String(strings.ToUpper(norm.NFD.String(name))))
}

func documentKey(collection, id string) string {
	return nameKey(collection + "/" + id)
}

// mayBeOtherFile reports whether a name looks like a file of the operating system or another program, or an unfinished
// write of a version before v3.
func mayBeOtherFile(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp")
}
