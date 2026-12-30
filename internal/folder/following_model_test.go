package folder_test

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

// world is one name in a main copy and in a replica that asks from time to time. It is never changed, so each step can go on from it in
// several ways.
type world struct {
	// list is what the main copy knows, and saved an earlier copy of it, which the owner can put back.
	list, saved register.Entry
	isSaved     bool
	hasFiles    bool

	own         register.Entry
	hasOwnFiles bool
	// known is the deletion that the replica has heard of since it has its files, or 0.
	known int
	// carriedOut has a bit for each deletion for which the replica has removed files.
	carriedOut uint

	// removed has a bit for each step at which a deletion was made that is over now.
	removed uint
	now     int
}

func timeOf(step int) time.Time { return time.Unix(int64(step), 0).UTC() }

// openMain does what the main copy does when it is opened: what has files is in use, unless the list says that it was deleted.
func (w *world) openMain() {
	if w.hasFiles && w.list.State != register.Deleted && w.list.State != register.Removing {
		w.list = register.Entry{State: register.Live, FinalDeletedAt: w.list.FinalDeletedAt}
	}
}

// worldSteps return false if they are not possible or change nothing.
var worldSteps = map[string]func(w *world) bool{
	"create": func(w *world) bool {
		if w.hasFiles || w.list.State != "" && w.list.State != register.Gone {
			return false
		}
		w.hasFiles = true
		w.openMain()
		return true
	},
	"delete": func(w *world) bool {
		if w.list.State != register.Live {
			return false
		}
		w.list.State, w.list.DeletedAt = register.Deleted, timeOf(w.now)
		return true
	},
	"restore": func(w *world) bool {
		if w.list.State != register.Deleted {
			return false
		}
		w.list = register.Entry{State: register.Live, FinalDeletedAt: w.list.FinalDeletedAt}
		return true
	},
	"time is over": func(w *world) bool {
		if w.list.State != register.Deleted {
			return false
		}
		w.list.State, w.list.FinalDeletedAt = register.Removing, w.list.DeletedAt
		w.removed |= 1 << w.list.DeletedAt.Unix()
		return true
	},
	"files are gone": func(w *world) bool {
		if w.list.State != register.Removing {
			return false
		}
		w.list.State, w.hasFiles = register.Gone, false
		return true
	},
	"lose list": func(w *world) bool {
		if w.list == (register.Entry{}) {
			return false
		}
		w.list = register.Entry{}
		w.openMain()
		return true
	},
	"save list": func(w *world) bool {
		if w.isSaved && w.saved == w.list {
			return false
		}
		w.saved, w.isSaved = w.list, true
		return true
	},
	"put old list back": func(w *world) bool {
		if !w.isSaved || w.saved == w.list {
			return false
		}
		w.list = w.saved
		w.openMain()
		return true
	},
	"lose folder": func(w *world) bool {
		wasThere := w.hasFiles
		w.hasFiles = false
		return wasThere
	},
	"copy folder from the backup": func(w *world) bool {
		if w.hasFiles || !w.hasOwnFiles {
			return false
		}
		w.hasFiles = true
		w.openMain()
		return true
	},
	"new backup": func(w *world) bool {
		wasThere := w.hasOwnFiles || w.own != (register.Entry{})
		w.own, w.hasOwnFiles, w.known, w.carriedOut = register.Entry{}, false, 0, 0
		return wasThere
	},
}

// ask lets the replica do what the main copy says now, and returns what is wrong with that.
func (w *world) ask() (problem string) {
	if w.list.State == "" {
		return "" // Without a mark, TakeOver does nothing.
	}
	next, removesFiles := folder.TakeOverModel(w.own, w.list)
	isFinal := w.known != 0 && w.list.FinalDeletedAt.Equal(timeOf(w.known))
	isRepeated := w.hasOwnFiles && isFinal && w.carriedOut&(1<<w.known) != 0
	switch {
	case removesFiles && isRepeated:
		return "the files go, although they are from a newer collection than the deletion"
	case removesFiles && w.hasOwnFiles && (w.known == 0 || w.removed&(1<<w.known) == 0):
		return "the files go, although the main copy never ended a deletion that the replica heard of"
	case !removesFiles && w.hasOwnFiles && isFinal && !isRepeated:
		return "the files stay, although the deletion is final that the replica heard of"
	}
	if removesFiles || next.State == register.Deleted && w.own.State != register.Deleted {
		next.IsAbsent = removesFiles && next.State == register.Deleted || !removesFiles && !w.hasOwnFiles
	}
	if removesFiles {
		if w.hasOwnFiles {
			w.carriedOut |= 1 << w.known
		}
		w.hasOwnFiles, w.known = false, 0
	}
	w.own = next
	if again, removes := folder.TakeOverModel(w.own, w.list); removes || again != w.own {
		return "the same marks change something again"
	}
	switch {
	case isRepeated: // It is reported, and the replica stays as it is.
		return ""
	case w.list.State == register.Deleted && w.own.State != register.Deleted, w.list.State == register.Live && w.own.State == register.Deleted:
		return "the replica did not follow a deletion or a restoration"
	case w.hasOwnFiles && w.list.State == register.Deleted:
		w.known = int(w.list.DeletedAt.Unix())
	case w.list.State == register.Live:
		w.known = 0
		if w.hasFiles { // The documents are copied.
			w.own, w.hasOwnFiles = register.Entry{State: register.Live, FinalDeletedAt: w.own.FinalDeletedAt}, true
		}
	}
	return ""
}

// The replica may have the only good copy of something, whatever happened to the main copy and to its list. So its files may only go if it has
// heard of a deletion that really ended on the main copy. This goes through everything that can happen in a few steps. As long as the replica
// does not ask, it is away.
func TestEverythingThatCanHappen(t *testing.T) {
	names := append(slices.Collect(maps.Keys(worldSteps)), "ask")
	slices.Sort(names)
	do := func(w *world, name string) (isPossible bool, problem string) {
		w.now++
		if name == "ask" {
			return true, w.ask()
		}
		return worldSteps[name](w), ""
	}
	count, removals := 0, 0
	var goOn func(before world, done []string, left int)
	goOn = func(before world, done []string, left int) {
		for _, name := range names {
			after := before
			if left == 0 || t.Failed() || name == "ask" && done[len(done)-1] == "ask" {
				continue
			}
			isPossible, problem := do(&after, name)
			if !isPossible {
				continue
			}
			count++
			if name == "ask" && before.hasOwnFiles && !after.hasOwnFiles {
				removals++
			}
			steps := append(done[:len(done):len(done)], name)
			if problem != "" {
				t.Errorf("%s: %s", strings.Join(steps, ", "), problem)
			}
			goOn(after, steps, left-1)
		}
	}
	for _, first := range [][]string{
		{"create", "ask"},
		{"create", "ask", "delete", "ask"},
		{"create", "delete", "time is over", "files are gone", "save list", "create", "ask"},
		{"create", "delete", "time is over", "files are gone", "create", "save list", "lose list", "ask"},
		{"create", "ask", "delete", "ask", "save list", "time is over", "ask", "files are gone", "create", "ask"},
	} {
		var start world
		for _, name := range first {
			if isPossible, problem := do(&start, name); !isPossible || problem != "" {
				t.Fatalf("%q in %q: %s", name, first, problem)
			}
		}
		goOn(start, first, 7)
	}
	if count < 500_000 || removals < 1000 {
		t.Errorf("there were only %d steps, and %d removals", count, removals)
	}
	t.Logf("%d steps, %d removals", count, removals)
}
