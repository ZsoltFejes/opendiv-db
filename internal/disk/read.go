package disk

import (
	"errors"
	"io"
	"syscall"
)

// sectorSize is the largest usual size of the parts of a drive that become unreadable together.
const sectorSize = 4096

// ReadAround reads length bytes from offset on, or fewer if the file ends before. Where the drive reports that a part cannot be
// read, there are zeros instead, and complete is false.
func ReadAround(file File, offset, length int64) (content []byte, complete bool, err error) {
	size, err := file.Size()
	if err != nil {
		return nil, false, err
	}
	content = make([]byte, max(0, min(length, size-offset)))
	if err := readFull(file, content, offset); !errors.Is(err, syscall.EIO) {
		return content, true, err
	}
	for start := int64(0); start < int64(len(content)); {
		// The parts follow the sectors of the file, so that a bad one costs nothing next to it.
		end := min(int64(len(content)), (offset+start)/sectorSize*sectorSize+sectorSize-offset)
		if err := readFull(file, content[start:end], offset+start); errors.Is(err, syscall.EIO) {
			clear(content[start:end])
		} else if err != nil {
			return nil, false, err
		}
		start = end
	}
	return content, false, nil
}

func readFull(file File, target []byte, offset int64) error {
	count, err := file.ReadAt(target, offset)
	if count == len(target) && errors.Is(err, io.EOF) {
		return nil
	}
	return err
}
