package testdamage_test

import (
	"maps"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// The other entries must stay, or a test would lose collections that it did not name.
func TestList(t *testing.T) {
	folder, want := t.TempDir(), map[string]register.Entry{}
	for _, step := range []struct {
		collection string
		entry      register.Entry
	}{{"Fruits", testdamage.Begun}, {"Orders", testdamage.InUse}, {"Fruits", testdamage.InUse}} {
		testdamage.List(t, disk.System{}, folder, step.collection, step.entry) // The first one finds no list.
		want[step.collection] = step.entry
		if entries, _, err := register.Read(disk.System{}, folder); err != nil || !maps.Equal(entries, want) {
			t.Errorf("the list has %+v, %v, want %+v", entries, err, want)
		}
	}
}
