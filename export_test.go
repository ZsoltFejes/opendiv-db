package opendivdb

import "github.com/ZsoltFejes/opendiv-db/v4/internal/disk"

// PromoteOnDisk is Promote with a disk of the test. Tests from outside the package use it.
func PromoteOnDisk(d disk.Disk, path string) (Promotion, error) { return promote(d, path) }
