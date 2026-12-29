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
  opendivdb serve    --config FILE    runs the database
  opendivdb backup   --config FILE    runs a live backup of a database on another system
  opendivdb promote  --config FILE    makes the backup an ordinary database; the backup must be stopped
  opendivdb version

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
	"serve":   serveCommand,
	"backup":  backupCommand,
	"promote": promoteCommand,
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
	if !found {
		return wrongUsage("this command does not exist")
	}
	file, err := settingsFile(options)
	if errors.Is(err, flag.ErrHelp) {
		return printTo(output, usage)
	}
	if err != nil {
		return err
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

// settingsFile returns the file from the option --config, or flag.ErrHelp if somebody asks for help.
func settingsFile(options []string) (string, error) {
	flags := flag.NewFlagSet("", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("config", "", "")
	err := flags.Parse(options)
	switch {
	case errors.Is(err, flag.ErrHelp):
		return "", err
	case err != nil || flags.NArg() > 0 || *file == "":
		return "", wrongUsage("the command needs --config FILE and nothing else")
	}
	return *file, nil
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
