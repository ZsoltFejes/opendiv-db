package opendivdb

import "github.com/ZsoltFejes/opendiv-db/v4/internal/disk"

// OpenOnDisk is Open with a disk of the test. Tests from outside the package need it if they also use a package that imports this one.
func OpenOnDisk(d disk.Disk, config Config) (*Database, error) {
	return openDatabase(d, config, asMainCopy)
}

// PromoteOnDisk is Promote with a disk of the test.
func PromoteOnDisk(d disk.Disk, path string) (Promotion, error) { return promote(d, path) }
