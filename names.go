package opendivdb

import (
	"strings"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/names"
)

func documentKey(collection, id string) string {
	return names.Key(collection + "/" + id)
}

// mayBeOtherFile reports whether a name looks like a file of the operating system or another program, or an unfinished
// write of a version before v3.
func mayBeOtherFile(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp")
}
