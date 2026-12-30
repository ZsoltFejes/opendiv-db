package replication_test

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
)

// The program with the main copy offers it to backups and uses the database as before.
func ExampleServer() {
	database, err := opendivdb.Open(opendivdb.Config{Path: "/data/main"})
	if err != nil {
		log.Fatal(err)
	}
	defer database.Close()
	server, err := replication.NewServer(database, os.Getenv("REPLICATION_KEY"))
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := server.ListenAndServe(ctx, ":7400"); err != nil {
		log.Fatal(err)
	}
}

// The program with the backup follows the main copy and logs once a minute how well that works.
func ExampleBackup() {
	backup, err := replication.OpenBackup(opendivdb.Config{Path: "/data/backup"}, "main.example:7400", os.Getenv("REPLICATION_KEY"))
	if err != nil {
		log.Fatal(err)
	}
	defer backup.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go func() {
		for range time.Tick(time.Minute) {
			status := backup.Status()
			log.Printf("up to date %v ago, problem: %v, not copied: %d", time.Since(status.UpToDate).Round(time.Second), status.Problem, status.NotCopiedCount)
			for _, document := range status.NotCopied {
				log.Printf("not copied: %s/%s: %v", document.Collection, document.ID, document.Reason)
			}
		}
	}()
	// An error means that somebody has to decide what to do, so starting again does not help.
	if err := backup.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
