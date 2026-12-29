package opendivdb

import "github.com/ZsoltFejes/opendiv-db/v4/internal/disk"

// OpenOnDisk is Open with a disk of the test. Tests from outside the package need it if they also use a package that imports this one.
func OpenOnDisk(d disk.Disk, config Config) (*Database, error) {
	return openDatabase(d, config, false, isUsable)
}
