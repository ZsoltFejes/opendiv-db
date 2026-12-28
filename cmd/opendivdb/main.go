// Command opendivdb offers a database to other programs, and keeps a live backup of it on another system.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
)

// version is set when the program is built for others, with -ldflags "-X main.version=...".
var version = "development"

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "opendivdb:", err)
		os.Exit(1)
	}
}

var errUsage = errors.New("unknown command, use: opendivdb version")

func run(arguments []string, output io.Writer) error {
	if !slices.Equal(arguments, []string{"version"}) {
		return errUsage
	}
	_, err := fmt.Fprintln(output, version)
	return err
}
