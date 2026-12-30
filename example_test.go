package opendivdb_test

import (
	"context"
	"fmt"
	"log"
	"os"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func Example() {
	directory, err := os.MkdirTemp("", "opendiv-db")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(directory)

	database, err := opendivdb.Open(opendivdb.Config{Path: directory, EncryptionKey: "the output of openssl rand -hex 32", Salt: "salt"})
	if err != nil {
		log.Fatal(err)
	}
	defer database.Close()
	type Fruit struct {
		Name  string
		Count int
	}
	fruits := database.Collection("Fruits")
	if _, err := fruits.Write("apple", Fruit{Name: "Apple", Count: 3}); err != nil {
		log.Fatal(err)
	}
	document, err := fruits.Document("apple")
	if err != nil {
		log.Fatal(err)
	}
	var apple Fruit
	if err := document.DataTo(&apple); err != nil {
		log.Fatal(err)
	}
	fmt.Println(apple.Name, apple.Count)
	// Output: Apple 3
}

func ExampleQuery_Subscribe() {
	directory, err := os.MkdirTemp("", "opendiv-db")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(directory)

	database, err := opendivdb.Open(opendivdb.Config{Path: directory})
	if err != nil {
		log.Fatal(err)
	}
	defer database.Close()
	fruits := database.Collection("Fruits")
	subscription, err := fruits.Where("Count", opendivdb.Greater, 2).Subscribe()
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Unsubscribe()

	for count := range 4 {
		if _, err := fruits.Write(fmt.Sprintf("fruit %d", count), map[string]int{"Count": count}); err != nil {
			log.Fatal(err)
		}
	}
	documents, err := subscription.Next(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	for _, document := range documents {
		fmt.Println(document.ID, string(document.Data))
	}
	// Output: fruit 3 {"Count":3}
}
