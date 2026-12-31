package main

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
)

func collectionsCommand(file string, output io.Writer) error {
	return useServer(file, func(ctx context.Context, database *client.Database, folder databaseFolder) error {
		collections, err := database.Collections(ctx)
		if err != nil {
			return err
		}
		deleted, err := database.DeletedCollections(ctx)
		if err != nil {
			return err
		}
		var inUse, restorable []string
		for _, collection := range collections {
			line := fmt.Sprintf("%q", collection.Name)
			if collection.Err != nil {
				line += fmt.Sprintf(" cannot be used: %v", folder.withoutPath(collection.Err))
			}
			inUse = append(inUse, line)
		}
		for _, collection := range deleted {
			restorable = append(restorable, fmt.Sprintf("%q, deleted on %s, time left: %s",
				collection.Name, shownTime(collection.DeletedAt), shownDuration(collection.TimeLeft)))
		}
		if len(inUse)+len(restorable) == 0 {
			return printTo(output, "There are no collections that can be used or restored.\n")
		}
		return printTo(output, strings.TrimPrefix(listing("Collections:", inUse)+listing("Deleted collections:", restorable), "\n"))
	})
}

// listing returns a paragraph with a line for each entry, or nothing if there are none.
func listing(heading string, entries []string) string {
	if len(entries) == 0 {
		return ""
	}
	return "\n" + heading + "\n- " + strings.Join(entries, "\n- ") + "\n"
}

func quoted(names []string) []string {
	texts := make([]string, 0, len(names))
	for _, name := range names {
		texts = append(texts, strconv.Quote(name))
	}
	return texts
}

func shownTime(moment time.Time) string { return moment.UTC().Format("2006-01-02 15:04 UTC") }

// shownDuration leaves out a part of an hour, so that nobody expects too much of the time that is left.
func shownDuration(left time.Duration) string {
	switch hours := int(left.Hours()); {
	case left == opendivdb.KeepForever:
		return "no end"
	case hours == 0:
		return "less than an hour"
	default:
		return fmt.Sprintf("%d days and %d hours", hours/24, hours%24)
	}
}

func deleteCollectionCommand(file, name string, output io.Writer) error {
	return useServer(file, func(ctx context.Context, database *client.Database, _ databaseFolder) error {
		err := database.DeleteCollection(ctx, name)
		if errors.Is(err, opendivdb.ErrNotFound) {
			return fmt.Errorf("there is no collection %q", name)
		}
		if err != nil {
			return mayBeDone(err)
		}
		if err := printTo(output, fmt.Sprintf("The collection %q is deleted.\n", name)); err != nil {
			return err
		}
		deleted, err := database.DeletedCollections(ctx)
		if err != nil {
			return err
		}
		for _, collection := range deleted {
			if collection.Name == name {
				return printTo(output, "Time left to restore it, which passes only while the database runs: "+shownDuration(collection.TimeLeft)+"\n")
			}
		}
		return printTo(output, "It cannot be restored any more.\n")
	})
}

// mayBeDone is for the error of a change, because the server can have made it although its answer was lost.
func mayBeDone(err error) error {
	return fmt.Errorf(`%w. "opendivdb collections" shows whether it was done`, err)
}

func restoreCollectionCommand(file, name string, output io.Writer) error {
	return useServer(file, func(ctx context.Context, database *client.Database, _ databaseFolder) error {
		err := database.RestoreCollection(ctx, name)
		if errors.Is(err, opendivdb.ErrNotFound) {
			return fmt.Errorf("there is no collection %q, or it cannot be restored any more", name)
		}
		if err != nil {
			return mayBeDone(err)
		}
		return printTo(output, fmt.Sprintf("The collection %q is not deleted any more. \"opendivdb collections\" says if there is a problem with it.\n", name))
	})
}

// useServer calls use with the database that "opendivdb serve" offers with the same settings, and with its folder.
func useServer(file string, use func(ctx context.Context, database *client.Database, folder databaseFolder) error) error {
	loaded, err := loadSettings(file)
	if err != nil {
		return err
	}
	config, err := loaded.clientConfig(os.LookupEnv)
	if err != nil {
		return loaded.problem(err)
	}
	ctx := context.Background()
	database, err := client.Connect(ctx, config)
	withoutValues := func() string {
		return strings.ReplaceAll(textWithoutPaths(err), config.CAFile, "the file of the certificate")
	}
	switch {
	case errors.Is(err, client.ErrWrongPassword):
		return fmt.Errorf("the password from %s is not the one of the server: %w", passwordSource.origin(), client.ErrWrongPassword)
	case errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, fs.ErrNotExist): // Only serve creates the certificate.
		return fmt.Errorf(`the database does not run with these settings. Start it with "opendivdb serve": %s`, withoutValues())
	case errors.As(err, new(x509.HostnameError)):
		return fmt.Errorf("%s. The certificate must be valid for the name in address, or for localhost if there is none", withoutValues())
	case err != nil:
		return errors.New(withoutValues())
	}
	defer database.Close()
	folder := databaseFolder{path: loaded.database.path}
	if err := use(ctx, database, folder); err != nil {
		return folder.withoutPath(err)
	}
	return nil
}

// clientConfig returns how to connect to the server on this computer that has the same settings.
func (s settings) clientConfig(environment func(string) (string, bool)) (client.Config, error) {
	if s.address == "" {
		return client.Config{}, errMissingAddress
	}
	password, err := s.password(environment)
	if err != nil {
		return client.Config{}, err
	}
	certificate := s.certificate
	if certificate == "" {
		if s.selfSignedFolder == "" {
			return client.Config{}, errMissingCertificate
		}
		certificate = filepath.Join(s.selfSignedFolder, certificateFileName)
	}
	return client.Config{Address: addressFromHere(s.address), Password: password, CAFile: certificate}, nil
}

// addressFromHere returns where programs on this computer reach a server that listens at address.
func addressFromHere(address string) string {
	host, port, _ := net.SplitHostPort(address) // The settings accept only what can be split.
	if ip, err := netip.ParseAddr(host); host == "" || err == nil && ip.IsUnspecified() {
		host = "localhost"
	}
	return net.JoinHostPort(host, port)
}
