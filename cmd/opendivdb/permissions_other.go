//go:build !unix

package main

// keepFilesPrivate does nothing, because there are no such permissions on this system. Files have those of their folder.
func keepFilesPrivate() {}
