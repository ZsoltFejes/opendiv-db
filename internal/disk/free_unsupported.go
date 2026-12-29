//go:build openbsd || netbsd

package disk

import "errors"

// Free returns an error, because the standard library has no way to find that out here.
func (System) Free(string) (int64, error) { return 0, errors.ErrUnsupported }
