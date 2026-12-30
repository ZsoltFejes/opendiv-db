package shelf_test

import (
	"errors"
	"reflect"
	"strconv"
	"sync"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

func TestWriteIf(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, flushing())
	var seen []shelf.Document
	accept := func(current shelf.Document) error {
		seen = append(seen, current)
		return nil
	}
	expectSeen := func(want ...shelf.Document) {
		t.Helper()
		if !reflect.DeepEqual(seen, want) {
			t.Errorf("the function got %+v, want %+v", seen, want)
		}
		seen = nil
	}
	first, err := s.WriteIf("apple", []byte("1"), accept)
	check(t, err)
	expectSeen(shelf.Document{})
	_, err = s.WriteIf("apple", []byte("2"), accept)
	check(t, err)
	expectSeen(shelf.Document{ID: "apple", Time: first, Data: []byte("1")})

	last := s.LastWrite()
	if _, err := s.WriteIf("apple", []byte("3"), func(shelf.Document) error { return errTest }); !errors.Is(err, errTest) {
		t.Errorf("WriteIf returned %v, want the error of the function", err)
	}
	if s.LastWrite() != last {
		t.Error("something was written although the function refused it")
	}
	expectStates(t, s, map[string]string{"apple": "2"})

	check(t, s.Delete("apple"))
	_, err = s.WriteIf("apple", []byte("4"), accept)
	check(t, err)
	expectSeen(shelf.Document{})
	d.FailPower()
	expectStates(t, open(t, d, flushing()), map[string]string{"apple": "4"})
}

// Nobody knows which version a damaged document has, or whether one exists that the damaged file could have.
func TestWriteIfOfUnreadableDocument(t *testing.T) {
	for _, damaged := range []string{"one document", "the file"} {
		d := newDisk(t)
		s := open(t, d, plain())
		write(t, s, "apple", "1")
		check(t, s.Close())
		startJournal(t, d)
		path := files(t, d, ".data")[0]
		content := d.Content(path)
		if damaged == "one document" {
			content[len(content)-1] ^= 1
		} else {
			content = content[:len(content)/2]
		}
		d.SetContent(path, content)
		s, err := shelf.Open(d, folder, plain())
		check(t, err)
		if damaged == "one document" {
			_, err = s.WriteIf("pear", []byte("2"), func(shelf.Document) error { return nil })
			check(t, err)
		}
		if _, err := s.WriteIf("apple", []byte("2"), func(shelf.Document) error {
			t.Errorf("with damage of %s, the function was called", damaged)
			return nil
		}); !errors.Is(err, shelf.ErrUnreadable) {
			t.Errorf("with damage of %s, WriteIf returned %v, want ErrUnreadable", damaged, err)
		}
	}
}

func TestWriteIfKeepsOthersOut(t *testing.T) {
	s := open(t, newDisk(t), plain())
	write(t, s, "total", "0")
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for done := 0; done < 100; {
				before, err := s.Read("total")
				if err != nil {
					t.Error(err)
					return
				}
				number, _ := strconv.Atoi(string(before.Data))
				_, err = s.WriteIf("total", []byte(strconv.Itoa(number+1)), func(current shelf.Document) error {
					if string(current.Data) != string(before.Data) {
						return errTest
					}
					return nil
				})
				switch {
				case err == nil:
					done++
				case !errors.Is(err, errTest):
					t.Error(err)
					return
				}
			}
		})
	}
	workers.Wait()
	expectStates(t, s, map[string]string{"total": "800"})
}

func TestCheckFolder(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.CheckFolder())
	check(t, d.Rename(folder, "db/elsewhere"))
	if err := s.CheckFolder(); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("without the folder, CheckFolder returned %v, want ErrUnavailable", err)
	}
	check(t, d.Rename("db/elsewhere", folder))
	check(t, s.CheckFolder())
	write(t, s, "apple", "2") // Looking changes nothing.
	check(t, s.Close())
	if err := s.CheckFolder(); !errors.Is(err, shelf.ErrClosed) || errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("after Close, CheckFolder returned %v, want ErrClosed", err)
	}
}
