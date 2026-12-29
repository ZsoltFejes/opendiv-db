//go:build unix

package main

import "syscall"

// keepFilesPrivate makes sure that only the user of this program can read the files that it creates from now on. Documents without
// encryption would be readable for every user of the computer otherwise. What others may read gets its permissions explicitly.
func keepFilesPrivate() {
	syscall.Umask(0o077)
}
