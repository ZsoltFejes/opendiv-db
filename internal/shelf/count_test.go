package shelf_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

func goOn() error { return nil }

func expectCount(t testing.TB, s *shelf.Shelf, want int) {
	t.Helper()
	if count, err := s.Count(goOn); err != nil || count != want {
		t.Errorf("Count returned %d, %v, want %d", count, err, want)
	}
}

func TestCount(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	expectCount(t, s, 0)
	for number := range 100 {
		write(t, s, fmt.Sprint(number), strings.Repeat("a", 200))
	}
	write(t, s, "7", "again")
	check(t, s.Delete("8"))
	maintain(t, s)
	if len(s.DataFiles()) < 2 {
		t.Fatal("the documents are in one file")
	}
	expectCount(t, s, 99)
	check(t, s.Close())
	s = open(t, d, splitting())
	expectCount(t, s, 99)
	ended := errors.New("only for this test")
	if _, err := s.Count(func() error { return ended }); !errors.Is(err, ended) {
		t.Errorf("Count returned %v, want the error of ended", err)
	}
	check(t, s.Close())
	if _, err := s.Count(goOn); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("Count returned %v after Close", err)
	}
}

// Nobody knows how many documents a damaged file had, also after another one took its place.
func TestCountWithDamage(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	if count, err := s.Count(goOn); err == nil {
		t.Errorf("Count returned %d, although a file is damaged", count)
	}
	for range s.After(0, "") { // This finds the damage.
	}
	if count, err := s.Count(goOn); !errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Count returned %d, %v, want ErrUnreadable", count, err)
	}
}
