// Command opendivdb offers a database to other programs, and keeps a live backup of it on another system.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
)

// version is set when the program is built for others, with -ldflags "-X main.version=...".
var version = "development"

const usage = `Usage:
  opendivdb serve         --config FILE    runs the database
  opendivdb backup        --config FILE    runs a live backup of a database on another system
  opendivdb promote       --config FILE    makes the backup an ordinary database; the backup must be stopped
  opendivdb rebuild-list  --config FILE    writes a damaged or missing list of the collections again; the program that uses the database must be stopped
  opendivdb version

While serve runs, these commands work with its database, on the same system and with the same settings:
  opendivdb collections         --config FILE         lists the collections, also the deleted ones that can be restored
  opendivdb delete-collection   --config FILE NAME    deletes a collection; it can be restored for the time in database.keep_deleted
  opendivdb restore-collection  --config FILE NAME    brings a deleted collection back
If NAME begins with "-", write "-- NAME".

serve and backup run until SIGTERM or SIGINT (Ctrl+C). They can take 10 seconds to stop then, because serve completes requests and
waits for the backup, and both close the database. A second signal ends the program at once.
The exit code is 0 after a signal, and 1 after an error or a second signal.
`

func main() {
	keepFilesPrivate()
	if err := run(os.Args[1:], os.Stdout); err != nil {
		if _, isLogged := errors.AsType[loggedError](err); !isLogged {
			fmt.Fprintln(os.Stderr, "opendivdb:", err)
		}
		os.Exit(1)
	}
}

// commands are those that need the settings, which are in file. They print their result to output.
var commands = map[string]func(file string, output io.Writer) error{
	"serve":        serveCommand,
	"backup":       backupCommand,
	"promote":      promoteCommand,
	"rebuild-list": rebuildListCommand,
	"collections":  collectionsCommand,
}

// namedCommands also need the name of a collection.
var namedCommands = map[string]func(file, name string, output io.Writer) error{
	"delete-collection":  deleteCollectionCommand,
	"restore-collection": restoreCollectionCommand,
}

// run does what the arguments say. No error shows an argument, because somebody can have written a password there.
func run(arguments []string, output io.Writer) error {
	if len(arguments) == 0 {
		return wrongUsage("the command is missing")
	}
	name, options := arguments[0], arguments[1:]
	switch name {
	case "help", "-h", "-help", "--help":
		return printTo(output, usage)
	case "version":
		if len(options) > 0 {
			return wrongUsage("nothing can follow the command version")
		}
		return printTo(output, version+"\n")
	}
	command, found := commands[name]
	namedCommand, needsName := namedCommands[name]
	if !found && !needsName {
		return wrongUsage("this command does not exist")
	}
	file, collection, err := parseOptions(options, needsName)
	if errors.Is(err, flag.ErrHelp) {
		return printTo(output, usage)
	}
	if err != nil {
		return err
	}
	if needsName {
		return namedCommand(file, collection, output)
	}
	return command(file, output)
}

func printTo(output io.Writer, text string) error {
	_, err := io.WriteString(output, text)
	return err
}

func wrongUsage(problem string) error {
	return errors.New(problem + "\n\n" + usage)
}

// parseOptions returns the file from the option --config, and the name of a collection behind it if the command needs one. It returns
// flag.ErrHelp if somebody asks for help.
func parseOptions(options []string, needsName bool) (file, collection string, err error) {
	flags := flag.NewFlagSet("", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&file, "config", "", "")
	err = flags.Parse(options)
	if errors.Is(err, flag.ErrHelp) {
		return "", "", err
	}
	if err != nil || file == "" || flags.NArg() > 1 || needsName != (flags.NArg() == 1) {
		return "", "", wrongUsage("the command needs --config FILE, then the NAME of a collection if it is about one, and nothing else")
	}
	return file, flags.Arg(0), nil
}

// newLog returns the log of the commands that keep running.
func newLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, nil))
}

// logStop writes why the program stops, which is an error unless somebody sent a signal.
func logStop(log *slog.Logger, reason error, attributes ...any) {
	attributes = append([]any{"reason", reason}, attributes...)
	if errors.Is(reason, errSignal) {
		log.Info("stopping", attributes...)
	} else {
		log.Error("stopping", attributes...)
	}
}
