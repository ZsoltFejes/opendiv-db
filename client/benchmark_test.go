package client

import (
	"fmt"
	"net"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

// benchmarkMessage is a short message of a chat.
type benchmarkMessage struct {
	Author string
	Text   string
	SentAt time.Time
}

func newBenchmarkMessage(number int) benchmarkMessage {
	return benchmarkMessage{
		Author: "Anna",
		Text:   fmt.Sprintf("This is message %d, which is about as long as most messages in a chat are.", number),
		SentAt: time.Date(2024, 5, 1, 0, 0, number, 0, time.UTC),
	}
}

// forPackageAndSDK runs the same benchmark with a database that is used directly, and with one on a server, over TLS and a real
// port of this computer. Both are encrypted.
func forPackageAndSDK(b *testing.B, benchmark func(b *testing.B, database anyDatabase)) {
	b.Run("package", func(b *testing.B) {
		benchmark(b, embeddedDatabase{openForBenchmark(b)})
	})
	b.Run("SDK", func(b *testing.B) {
		benchmark(b, remoteDatabase{connectOverPort(b, openForBenchmark(b)), b.Context()})
	})
}

func openForBenchmark(b *testing.B) *opendivdb.Database {
	b.Helper()
	database, err := opendivdb.Open(opendivdb.Config{Path: b.TempDir(), EncryptionKey: "only for tests, 26 characters", Salt: "salt"})
	if err != nil {
		b.Fatal(err)
	}
	closeAtEnd(b, database)
	return database
}

// connectOverPort offers the database at a port of this computer until the end of the benchmark, and returns the connection to it.
func connectOverPort(b *testing.B, database *opendivdb.Database) *Database {
	b.Helper()
	certificate, _ := testnetwork.Certificate(b, "localhost")
	databaseServer, err := server.New(database, server.Config{Password: testPassword, Certificate: certificate})
	if err != nil {
		b.Fatal(err)
	}
	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		b.Skip(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- databaseServer.Serve(b.Context(), listener) }()
	b.Cleanup(func() {
		if err := <-ended; err != nil {
			b.Error(err)
		}
	})
	port := listener.Addr().(*net.TCPAddr).Port
	connected, err := Connect(b.Context(), Config{
		Address:  fmt.Sprintf("localhost:%d", port),
		Password: testPassword,
		CAFile:   caFile(b, certificate),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { connected.Close() })
	return connected
}

func BenchmarkWrite(b *testing.B) {
	forPackageAndSDK(b, func(b *testing.B, database anyDatabase) {
		messages := database.Collection("room-42")
		for number := 0; b.Loop(); number++ {
			if _, err := messages.Add(newBenchmarkMessage(number)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkRead reads a document that is in the memory of the database, as most are that are used often.
func BenchmarkRead(b *testing.B) {
	forPackageAndSDK(b, func(b *testing.B, database anyDatabase) {
		messages := database.Collection("room-42")
		if _, err := messages.Write("message", newBenchmarkMessage(1)); err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			if _, err := messages.Document("message"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkArrival measures the time from the beginning of a write until a subscriber has the changed result, which is the latest
// 50 messages. Every change reads the whole collection again, so its size matters.
func BenchmarkArrival(b *testing.B) {
	for _, count := range []int{100, 1000} {
		b.Run(fmt.Sprintf("documents=%d", count), func(b *testing.B) {
			forPackageAndSDK(b, func(b *testing.B, database anyDatabase) { benchmarkArrival(b, database, count) })
		})
	}
}

func benchmarkArrival(b *testing.B, database anyDatabase, count int) {
	messages := database.Collection("room-42")
	for number := range count {
		if _, err := messages.Write(fmt.Sprint(number), newBenchmarkMessage(number)); err != nil {
			b.Fatal(err)
		}
	}
	subscription, err := messages.OrderBy("SentAt", opendivdb.Descending).Limit(50).Subscribe()
	if err != nil {
		b.Fatal(err)
	}
	defer subscription.Unsubscribe()
	if _, err := subscription.Next(b.Context()); err != nil {
		b.Fatal(err)
	}
	newest := fmt.Sprint(count - 1)
	for b.Loop() {
		written, err := messages.Write(newest, newBenchmarkMessage(count-1))
		if err != nil {
			b.Fatal(err)
		}
		documents, err := subscription.Next(b.Context())
		if err != nil {
			b.Fatal(err)
		}
		if len(documents) != 50 || !documents[0].UpdatedAt.Equal(written.UpdatedAt) {
			b.Fatal("the result does not have the change")
		}
	}
}
