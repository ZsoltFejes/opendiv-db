package encryption

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
)

// oldFormat reads content written by versions before v3: JSON padded with zero bytes and encrypted one block at a time.
// Those versions removed every zero byte from both ends of the encrypted content, including ones that were part of it.
type oldFormat struct {
	block cipher.Block
}

// decrypt puts the removed zero bytes back. Their number is known from the block size, but not how many belong at each
// end, so it tries every split until the content is valid JSON.
func (o oldFormat) decrypt(stored []byte) ([]byte, error) {
	missing := (aes.BlockSize - len(stored)%aes.BlockSize) % aes.BlockSize
	complete := make([]byte, len(stored)+missing)
	plain := make([]byte, len(complete))
	for leading := range missing + 1 {
		clear(complete)
		copy(complete[leading:], stored)
		for offset := 0; offset < len(complete); offset += aes.BlockSize {
			o.block.Decrypt(plain[offset:], complete[offset:])
		}
		if content := bytes.TrimRight(plain, "\x00"); json.Valid(content) {
			return content, nil
		}
	}
	return nil, errUnreadable
}
