package opendivdb_test

import (
	"bufio"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// expectContents compares everything in a database with what it must have: the data of each document by collection and ID.
func expectContents(t *testing.T, database *opendivdb.Database, want map[opendivdb.DocumentName]string) {
	t.Helper()
	got := map[opendivdb.DocumentName]string{}
	states, err := database.Collections()
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range states {
		documents, err := database.Collection(state.Name).Documents()
		if err != nil {
			t.Fatal(err)
		}
		if !slices.IsSorted(ids(documents)) {
			t.Fatalf("the documents of %s are not sorted by ID", state.Name)
		}
		count := 0
		for document, err := range database.Collection(state.Name).All() {
			if err != nil {
				t.Fatal(err)
			}
			got[opendivdb.DocumentName{Collection: state.Name, ID: document.ID}] = string(document.Data)
			count++
		}
		if count != len(documents) {
			t.Fatalf("Documents of %s returned %d, and All %d", state.Name, len(documents), count)
		}
	}
	if !maps.Equal(got, want) {
		t.Fatalf("the database has %d documents that are not as expected, want %d", len(got), len(want))
	}
}

func TestRandomOperations(t *testing.T) {
	for name, config := range configurations {
		t.Run(name, func(t *testing.T) {
			seed := uint64(time.Now().UnixNano())
			t.Logf("seed %d", seed)
			random := rand.New(rand.NewPCG(seed, 1))
			config.Path = t.TempDir()
			database := open(t, config)
			want := map[opendivdb.DocumentName]string{}
			for operation := range 50_000 { // in each of the two configurations
				name := opendivdb.DocumentName{Collection: []string{"Fruits", "Vegetables", "Herbs"}[random.IntN(3)], ID: fmt.Sprint(random.IntN(300))}
				collection := database.Collection(name.Collection)
				current, isThere := want[name]
				value := fmt.Sprint(operation, strings.Repeat("x", random.IntN(1000)))
				if random.IntN(2000) == 0 {
					before := maps.Clone(want)
					maps.DeleteFunc(before, func(one opendivdb.DocumentName, _ string) bool { return one.Collection != name.Collection })
					err := database.DeleteCollection(name.Collection)
					if err != nil && (len(before) > 0 || !errors.Is(err, opendivdb.ErrNotFound)) {
						t.Fatalf("operation %d: DeleteCollection returned %v", operation, err)
					}
					if err != nil {
						continue // Nobody wrote to it yet.
					}
					if _, err := collection.Write(name.ID, value); !errors.Is(err, opendivdb.ErrCollectionDeleted) {
						t.Fatalf("operation %d: Write to a deleted collection returned %v", operation, err)
					}
					maps.DeleteFunc(want, func(one opendivdb.DocumentName, _ string) bool { return one.Collection == name.Collection })
					if random.IntN(2) == 0 {
						database = openAgain(t, database, config)
					}
					expectContents(t, database, want)
					restoreCollection(t, database, name.Collection)
					maps.Copy(want, before)
					expectContents(t, database, want)
					continue
				}
				switch random.IntN(6) {
				case 0, 1:
					want[name] = string(write(t, collection, name.ID, value).Data)
				case 2:
					if err := collection.Delete(name.ID); err != nil {
						t.Fatal(err)
					}
					delete(want, name)
				case 3, 4:
					document, err := collection.Document(name.ID)
					if isThere != (err == nil) || !isThere && !errors.Is(err, opendivdb.ErrNotFound) || string(document.Data) != current {
						t.Fatalf("operation %d: Document returned %.50s, %v, want %.50s", operation, document.Data, err, current)
					}
				case 5:
					previous, _ := collection.Document(name.ID)
					if random.IntN(2) == 0 {
						previous.UpdatedAt = previous.UpdatedAt.Add(-1)
						if _, err := collection.WriteIfUnchanged(name.ID, previous, value); !errors.Is(err, opendivdb.ErrChanged) {
							t.Fatalf("operation %d: WriteIfUnchanged after another version returned %v", operation, err)
						}
						break
					}
					want[name] = string(writeIfUnchanged(t, collection, name.ID, previous, value).Data)
				}
				if random.IntN(5000) == 0 {
					expectContents(t, database, want)
				}
				if random.IntN(5000) == 0 {
					database = openAgain(t, database, config)
				}
			}
			expectContents(t, openAgain(t, database, config), want)
		})
	}
}

const (
	writerFolder  = "OPENDIVDB_TEST_WRITER"
	writerFlushes = "OPENDIVDB_TEST_WRITER_FLUSHES"
)

// killedWriters is how many goroutines writeUntilKilled has.
const killedWriters = 4

// operationOf returns what a goroutine of writeUntilKilled does in a round. Because 50 and 7 have no common factor, each document is written
// and deleted again and again.
func operationOf(writer int, round int64) (id string, isDeletion bool) {
	return fmt.Sprintf("%d-%d", writer, round%50), round%7 == 6
}

// writeUntilKilled writes rising numbers to a few documents of each goroutine and deletes some, and prints each operation after it was
// confirmed.
func writeUntilKilled(t *testing.T, folder string, flushes bool) {
	database, err := opendivdb.Open(opendivdb.Config{Path: folder, FlushWrites: flushes})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now().UnixNano() // Numbers must rise from one program to the next.
	var writers sync.WaitGroup
	for writer := range killedWriters {
		writers.Go(func() {
			for round := int64(0); ; round++ {
				id, isDeletion := operationOf(writer, round)
				number := started + round
				var err error
				if isDeletion {
					err = database.Collection("Numbers").Delete(id)
				} else {
					_, err = database.Collection("Numbers").Write(id, writtenNumber{Number: number, Text: strings.Repeat("x", 1000)})
				}
				if err != nil { // The other goroutines would go on until the program is killed, and nobody would hear of it.
					fmt.Printf("writing: %v\n", err)
					os.Exit(1)
				}
				fmt.Printf("confirmed %d %d %d\n", writer, round, number)
			}
		})
	}
	writers.Wait()
}

type writtenNumber struct {
	Number int64
	Text   string
}

func TestKilledWriter(t *testing.T) {
	if folder := os.Getenv(writerFolder); folder != "" {
		writeUntilKilled(t, folder, os.Getenv(writerFlushes) != "")
		return
	}
	type state struct {
		number    int64
		isDeleted bool
	}
	folder := t.TempDir()
	last := map[string]state{}
	count, deletions := 0, 0
	for round := range 20 {
		writer := exec.Command(os.Args[0], "-test.run=^TestKilledWriter$")
		writer.Env = append(os.Environ(), writerFolder+"="+folder)
		if round%2 == 1 {
			writer.Env = append(writer.Env, writerFlushes+"=yes")
		}
		output, err := writer.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.Start(); err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewReader(output)
		var next [killedWriters]int64 // the round of each goroutine that may have been done without being printed
		// It is killed a random time after each goroutine has done a random number of operations, so one that hangs before that is noticed. A
		// quick computer does thousands in this time, so journals and data files are replaced too. A busy one may do none.
		isKilledSoon, enough := false, 1+rand.Int64N(20)
		killing := time.AfterFunc(time.Minute, func() { _ = writer.Process.Kill() })
		for {
			line, err := lines.ReadString('\n')
			if err != nil { // The last line can be cut.
				break
			}
			var number int64
			var goroutine int
			var done int64
			if _, err := fmt.Sscanf(line, "confirmed %d %d %d", &goroutine, &done, &number); err != nil {
				t.Errorf("the writer printed %q", line)
				continue
			}
			id, isDeletion := operationOf(goroutine, done)
			last[id], next[goroutine] = state{number: number, isDeleted: isDeletion}, done+1
			count++
			if isDeletion {
				deletions++
			}
			if !isKilledSoon && slices.Min(next[:]) >= enough {
				isKilledSoon = true
				killing.Reset(time.Duration(rand.IntN(100)) * time.Millisecond)
			}
		}
		killing.Stop()
		err = writer.Wait()
		if status, isKnown := writer.ProcessState.Sys().(syscall.WaitStatus); !isKnown || status.Signal() != syscall.SIGKILL || !isKilledSoon {
			t.Fatalf("round %d: the writer ended with %v after %v operations of its goroutines, want that it is killed after %d of each", round, err, next, enough)
		}

		isDeletionOpen := map[string]bool{} // what the operations do that may have been done, by the ID of their document
		for writer, done := range next {
			id, isDeletion := operationOf(writer, done)
			isDeletionOpen[id] = isDeletion
		}
		database := open(t, opendivdb.Config{Path: folder})
		for id, wanted := range last {
			var stored writtenNumber
			document, err := database.Collection("Numbers").Document(id)
			if err == nil {
				err = document.DataTo(&stored)
			}
			found := state{number: stored.Number, isDeleted: errors.Is(err, opendivdb.ErrNotFound)}
			if err != nil && !found.isDeleted {
				t.Errorf("round %d: document %s: %v", round, id, err)
				continue
			}
			isRight := found.isDeleted == wanted.isDeleted && (found.isDeleted || found.number == wanted.number)
			isDeletion, isOpen := isDeletionOpen[id]
			isLater := isOpen && found.isDeleted == isDeletion && (found.isDeleted || found.number > wanted.number)
			if !isRight && !isLater {
				t.Errorf("round %d: document %s is %+v, but %+v was confirmed", round, id, found, wanted)
			}
			if !isRight {
				last[id] = found
			}
		}
		closeNow(t, database)
		if t.Failed() {
			return
		}
	}
	// Usually there are thousands. A computer that is busy with other things does fewer.
	if count < 200 || deletions < 20 {
		t.Errorf("only %d operations were confirmed, of which %d were deletions", count, deletions)
	}
}
