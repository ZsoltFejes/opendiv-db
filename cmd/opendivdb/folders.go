package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/text/unicode/norm"
)

// liesInside returns whether inner is the folder outer or somewhere in it, also if links lead there or the folders do not exist
// yet. Both paths must be absolute.
func liesInside(inner, outer string) bool {
	// Going up from the path itself finds a link in outer that leads somewhere else, and going up from where it leads finds a
	// link from somewhere else into outer.
	for _, start := range []string{inner, withoutLinks(inner)} {
		for folder := start; ; folder = filepath.Dir(folder) {
			if sameFolder(folder, outer) {
				return true
			}
			if folder == filepath.Dir(folder) {
				break
			}
		}
	}
	return false
}

// withoutLinks returns the path to which path leads. The part of it that does not exist stays as it is.
func withoutLinks(path string) string {
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil {
		return resolved
	}
	parent := filepath.Dir(path)
	if parent == path {
		return path
	}
	return filepath.Join(withoutLinks(parent), filepath.Base(path))
}

// hasBrokenLink returns whether path leads through a link that cannot be followed.
func hasBrokenLink(path string) bool {
	for folder := path; folder != filepath.Dir(folder); folder = filepath.Dir(folder) {
		if _, err := os.Stat(folder); err == nil {
			return false
		}
		if information, err := os.Lstat(folder); err == nil && information.Mode()&fs.ModeSymlink != 0 {
			return true
		}
	}
	return false
}

// sameFolder asks the disk, which knows about links and whether letter case matters. Folders that do not exist are the same if
// they have the same name in the same folder. Letter case and how Unicode builds the letters do not count then, because the disk
// cannot be asked.
func sameFolder(a, b string) bool {
	informationA, errA := os.Stat(a)
	informationB, errB := os.Stat(b)
	if errA == nil && errB == nil {
		return os.SameFile(informationA, informationB)
	}
	if errA == nil || errB == nil || a == filepath.Dir(a) || b == filepath.Dir(b) {
		return false
	}
	return strings.EqualFold(norm.NFD.String(filepath.Base(a)), norm.NFD.String(filepath.Base(b))) && sameFolder(filepath.Dir(a), filepath.Dir(b))
}
