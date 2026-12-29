package client_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

const password = "correct horse battery staple"

// startServer runs a server for an empty database until stop is called.
func startServer() (address, caFile string, stop func()) {
	directory, err := os.MkdirTemp("", "opendiv-db")
	if err != nil {
		log.Fatal(err)
	}
	database, err := opendivdb.Open(opendivdb.Config{Path: filepath.Join(directory, "data")})
	if err != nil {
		log.Fatal(err)
	}
	caFile = filepath.Join(directory, "ca.crt")
	databaseServer, err := server.New(database, server.Config{Password: password, Certificate: selfSigned(caFile)})
	if err != nil {
		log.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error)
	go func() { ended <- databaseServer.Serve(ctx, listener) }()
	return listener.Addr().String(), caFile, func() {
		cancel()
		if err := <-ended; err != nil {
			log.Fatal(err)
		}
		if err := database.Close(); err != nil {
			log.Fatal(err)
		}
		os.RemoveAll(directory)
	}
}

// selfSigned returns a certificate for this computer and writes it to a file for the clients.
func selfSigned(path string) tls.Certificate {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		log.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	encoded, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: encoded}), 0o600); err != nil {
		log.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{encoded}, PrivateKey: key}
}

func Example() {
	address, caFile, stop := startServer()
	defer stop()

	ctx := context.Background()
	database, err := client.Connect(ctx, client.Config{Address: address, Password: password, CAFile: caFile})
	if err != nil {
		log.Fatal(err)
	}
	defer database.Close()

	type Message struct{ Text string }
	messages := database.Collection("room-42")
	added, err := messages.Add(ctx, Message{Text: "Hello"})
	if err != nil {
		log.Fatal(err)
	}
	document, err := messages.Document(ctx, added.ID)
	if err != nil {
		log.Fatal(err)
	}
	var message Message
	if err := document.DataTo(&message); err != nil {
		log.Fatal(err)
	}
	fmt.Println(message.Text)
	// Output: Hello
}

// The latest messages come first, and older ones when somebody asks for them.
func ExampleQuery_After() {
	address, caFile, stop := startServer()
	defer stop()

	ctx := context.Background()
	database, err := client.Connect(ctx, client.Config{Address: address, Password: password, CAFile: caFile})
	if err != nil {
		log.Fatal(err)
	}
	defer database.Close()

	type Message struct{ SentAt time.Time }
	messages := database.Collection("room-42")
	for hour := range 5 {
		message := Message{SentAt: time.Date(2024, 5, 1, hour, 0, 0, 0, time.UTC)}
		if _, err := messages.Write(ctx, fmt.Sprintf("message %d", hour), message); err != nil {
			log.Fatal(err)
		}
	}
	latest := messages.OrderBy("SentAt", opendivdb.Descending).Limit(2)
	documents, err := latest.Documents(ctx)
	if err != nil {
		log.Fatal(err)
	}
	older, err := latest.After(documents[len(documents)-1]).Documents(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, document := range append(documents, older...) {
		fmt.Println(document.ID)
	}
	// Output:
	// message 4
	// message 3
	// message 2
	// message 1
}

// A chat shows the latest messages and learns about each new one, whoever sends it.
func ExampleQuery_Subscribe() {
	address, caFile, stop := startServer()
	defer stop()

	ctx := context.Background()
	database, err := client.Connect(ctx, client.Config{Address: address, Password: password, CAFile: caFile})
	if err != nil {
		log.Fatal(err)
	}
	defer database.Close()

	type Message struct{ Number int }
	messages := database.Collection("room-42")
	subscription, err := messages.OrderBy("Number", opendivdb.Descending).Limit(2).Subscribe(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Unsubscribe()
	for number := range 4 {
		documents, err := subscription.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(len(documents), "messages")
		for _, document := range documents {
			fmt.Println(" ", document.ID)
		}
		if _, err := messages.Write(ctx, fmt.Sprintf("message %d", number), Message{Number: number}); err != nil {
			log.Fatal(err)
		}
	}
	// Output:
	// 0 messages
	// 1 messages
	//   message 0
	// 2 messages
	//   message 1
	//   message 0
	// 2 messages
	//   message 2
	//   message 1
}

func ExampleCollection_WriteIfUnchanged() {
	address, caFile, stop := startServer()
	defer stop()

	ctx := context.Background()
	database, err := client.Connect(ctx, client.Config{Address: address, Password: password, CAFile: caFile})
	if err != nil {
		log.Fatal(err)
	}
	defer database.Close()

	groups := database.Collection("groups")
	addMember := func(name string) error {
		for {
			document, err := groups.Document(ctx, "room-42")
			var members []string
			if err == nil {
				err = document.DataTo(&members)
			}
			if err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
				return err
			}
			_, err = groups.WriteIfUnchanged(ctx, "room-42", document, append(members, name))
			if !errors.Is(err, opendivdb.ErrChanged) {
				return err
			}
			// Somebody was faster, so the list has to be read again.
		}
	}
	for _, name := range []string{"Anna", "Ben"} {
		if err := addMember(name); err != nil {
			log.Fatal(err)
		}
	}
	document, err := groups.Document(ctx, "room-42")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(document.Data))
	// Output: ["Anna","Ben"]
}
