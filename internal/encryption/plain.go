package encryption

import (
	"bytes"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// Plain leaves the content of all files as it is.
type Plain struct{}

// ForFile returns a cipher that does not encrypt.
func (Plain) ForFile([]byte) (fileCipher record.Cipher, check [checkSize]byte, err error) {
	return plainCipher{}, check, nil
}

type plainCipher struct{}

func (plainCipher) Seal(target, plain, _ []byte) []byte { return append(target, plain...) }

func (plainCipher) Open(sealed, _ []byte) ([]byte, error) { return bytes.Clone(sealed), nil }

func (plainCipher) Overhead() int { return 0 }
