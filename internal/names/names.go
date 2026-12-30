// Package names compares names of collections the way disks do.
package names

import (
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// Key returns the same key for names that a disk may take for the same folder, because they differ only in letter case or in how
// Unicode builds the letters. There can be only one collection with a key, also on disks that tell the names apart.
func Key(name string) string {
	// ToUpper is needed because folding alone keeps the two cases of Cherokee letters apart.
	return norm.NFD.String(cases.Fold().String(strings.ToUpper(norm.NFD.String(name))))
}
