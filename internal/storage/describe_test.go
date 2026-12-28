package storage

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

func TestNamesRefusedByTheDisk(t *testing.T) {
	for name, test := range map[string]struct {
		err     error
		refused bool
	}{
		"too long":                      {&os.PathError{Op: "open", Err: syscall.ENAMETOOLONG}, true},
		"not valid UTF-8":               {&os.PathError{Op: "open", Err: syscall.EILSEQ}, true},
		"character of a document ID":    {&os.LinkError{Op: "rename", Err: syscall.EINVAL}, true},
		"character of a collection":     {&os.PathError{Op: "mkdir", Err: syscall.EINVAL}, true},
		"flushing is not supported":     {&os.PathError{Op: "sync", Err: syscall.EINVAL}, false},
		"disk is full":                  {&os.PathError{Op: "write", Err: syscall.ENOSPC}, false},
		"no permission to replace file": {&os.LinkError{Op: "rename", Err: syscall.EACCES}, false},
	} {
		if err := describe("writing document", "Fruits/apple", test.err); errors.Is(err, ErrInvalidName) != test.refused {
			t.Errorf("%s: %v, want ErrInvalidName: %t", name, err, test.refused)
		}
	}
}
