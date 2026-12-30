package register

// Encode returns a copy of the file with any content.
func Encode(version byte, revision uint64, body []byte) []byte {
	return encode(version, revision, body)
}
