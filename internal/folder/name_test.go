package folder_test

import (
	"errors"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
)

func TestCheckCollection(t *testing.T) {
	for name, isValid := range map[string]bool{
		"Fruits": true, "k\u00e9k": true, "with space": true, ".hidden": true, "old.tmp": true, ".opendivdb": true, "lost": true,
		"": false, ".": false, "..": false, "a/b": false, `a\b`: false, "a\x00b": false,
		"a\xffb": false, "\xc3": false, // not UTF-8
		folder.LostAndFound: false, ".opendivdb-lock": false, ".opendivdb-identity": false, ".OpenDivDB-other": false,
	} {
		if err := folder.CheckCollection(name); (err == nil) != isValid || !isValid && !errors.Is(err, folder.ErrInvalidName) {
			t.Errorf("CheckCollection(%q) returned %v, want valid %t", name, err, isValid)
		}
	}
}
