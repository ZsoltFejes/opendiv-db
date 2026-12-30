// Command docker runs a main copy or a backup in a container, for the tests in this folder:
//
//	docker fill FOLDER COUNT          writes documents
//	docker main FOLDER [writing]      serves the main copy, and also changes documents all the time
//	docker backup FOLDER ADDRESS      follows the main copy, and prints its status as JSON
//	docker promote FOLDER             makes the backup a main copy
//	docker compare MAIN BACKUP        fails if the copies differ
//
// The environment variable OPENDIVDB_KEY has the key for the connection.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
)

const (
	listenAddress  = ":7400"
	statusInterval = 100 * time.Millisecond
	// changedDocuments is how many documents of each collection the writing main copy changes.
	changedDocuments = 3000
)

// statusLine is what the backup prints.
type statusLine struct {
	Connected bool
	UpToDate  time.Time
	NotCopied int
	Problem   string
}

func main() {
	log.SetFlags(0)
	// Docker and Kubernetes end a container with SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, arguments []string) error {
	if len(arguments) < 2 {
		return errors.New("a command and a folder are needed")
	}
	command, folder, option := arguments[0], arguments[1], ""
	if len(arguments) > 2 {
		option = arguments[2]
	}
	switch command {
	case "fill":
		return fill(folder, option)
	case "main":
		return serve(ctx, folder, option == "writing")
	case "backup":
		return follow(ctx, folder, option)
	case "promote":
		_, err := opendivdb.Promote(folder)
		return err
	case "compare":
		return compare(folder, option)
	}
	return fmt.Errorf("unknown command %q", command)
}

// closeInto closes a database or a backup, and adds a failure to the error that its caller returns.
func closeInto(result *error, opened io.Closer) {
	*result = errors.Join(*result, opened.Close())
}

func fill(folder, countText string) (result error) {
	count, err := strconv.Atoi(countText)
	if err != nil {
		return err
	}
	database, err := opendivdb.Open(opendivdb.Config{Path: folder})
	if err != nil {
		return err
	}
	defer closeInto(&result, database)
	for number := range count {
		if _, err := database.Collection("Fruits").Write(documentID(number), number); err != nil {
			return err
		}
	}
	return nil
}

func documentID(number int) string {
	return fmt.Sprintf("%06d", number)
}

func serve(ctx context.Context, folder string, writing bool) (result error) {
	database, err := opendivdb.Open(opendivdb.Config{Path: folder})
	if err != nil {
		return err
	}
	defer closeInto(&result, database)
	server, err := replication.NewServer(database, os.Getenv("OPENDIVDB_KEY"))
	if err != nil {
		return err
	}
	// Without this, changeDocuments would not end if the server cannot listen.
	ctx, stop := context.WithCancel(ctx)
	var writer sync.WaitGroup
	defer writer.Wait()
	defer stop()
	if writing {
		writer.Go(func() { changeDocuments(ctx, database) })
	}
	return server.ListenAndServe(ctx, listenAddress)
}

// changeDocuments writes and deletes documents at random until ctx ends. It goes on after errors, as a full volume can get
// space again.
func changeDocuments(ctx context.Context, database *opendivdb.Database) {
	names := []string{"Fruits", "Herbs"}
	for ctx.Err() == nil {
		time.Sleep(rand.N(4 * time.Millisecond))
		collection, id := database.Collection(names[rand.IntN(len(names))]), documentID(rand.IntN(changedDocuments))
		var err error
		if rand.IntN(4) == 0 {
			err = collection.Delete(id)
		} else {
			_, err = collection.Write(id, time.Now().UnixNano())
		}
		if err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
			log.Print("changing a document: ", err)
		}
	}
}

func follow(ctx context.Context, folder, address string) (result error) {
	backup, err := replication.OpenBackup(opendivdb.Config{Path: folder}, address, os.Getenv("OPENDIVDB_KEY"))
	if err != nil {
		return err
	}
	defer closeInto(&result, backup)
	ctx, stop := context.WithCancel(ctx)
	var printer sync.WaitGroup
	defer printer.Wait()
	defer stop()
	printer.Go(func() { printStatus(ctx, backup) })
	return backup.Run(ctx)
}

func printStatus(ctx context.Context, backup *replication.Backup) {
	ticker := time.NewTicker(statusInterval)
	defer ticker.Stop()
	encoder := json.NewEncoder(os.Stdout)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		status := backup.Status()
		line := statusLine{Connected: status.Connected, UpToDate: status.UpToDate, NotCopied: status.NotCopiedCount}
		if status.Problem != nil {
			line.Problem = status.Problem.Error()
		}
		if err := encoder.Encode(line); err != nil {
			log.Print("printing the status: ", err)
		}
	}
}

func compare(mainFolder, backupFolder string) (result error) {
	database, err := opendivdb.Open(opendivdb.Config{Path: mainFolder})
	if err != nil {
		return err
	}
	defer closeInto(&result, database)
	replica, err := opendivdb.OpenReplica(opendivdb.Config{Path: backupFolder})
	if err != nil {
		return err
	}
	defer closeInto(&result, replica)
	original, mainErr := contents(database)
	copied, backupErr := contents(replica.Database())
	if err := errors.Join(mainErr, backupErr); err != nil {
		return err
	}
	different := 0
	for name, content := range original {
		if copied[name] != content {
			different++
		}
	}
	for name := range copied {
		if _, found := original[name]; !found {
			different++
		}
	}
	fmt.Printf("%d documents on the main copy, %d in the backup, %d differences\n", len(original), len(copied), different)
	if different > 0 {
		return errors.New("the copies differ")
	}
	return nil
}

// contents returns the time and the data of each document by its name.
func contents(database *opendivdb.Database) (map[string]string, error) {
	collections, err := database.Collections()
	if err != nil {
		return nil, err
	}
	found := make(map[string]string)
	for _, collection := range collections {
		for document, err := range database.Collection(collection.Name).All() {
			if err != nil {
				return nil, err
			}
			found[collection.Name+"/"+document.ID] = document.UpdatedAt.String() + string(document.Data)
		}
	}
	return found, nil
}
