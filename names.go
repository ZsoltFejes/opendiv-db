package opendivdb

import (
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// nameKey returns the same key for all names that some disk stores in the same file: names that differ only in letter
// case or in how Unicode builds the letters. Whatever is kept per document or collection must be found by this key.
func nameKey(name string) string {
	return norm.NFD.String(cases.Fold().String(norm.NFD.String(name)))
}

func documentKey(collection, id string) string {
	return nameKey(collection + "/" + id)
}

// mayBeOtherFile reports whether a name looks like a file of the operating system or another program, or an unfinished
// write of a version before v3.
func mayBeOtherFile(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp")
}
