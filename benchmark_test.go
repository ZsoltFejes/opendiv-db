package opendivdb_test

import (
	"strconv"
	"sync"
	"testing"
)

func BenchmarkWriteSerial(b *testing.B) {
	for name, config := range configurations {
		b.Run(name, func(b *testing.B) {
			collection := open(b, config).Collection("Fruits")
			b.ReportAllocs()
			for number := 0; b.Loop(); number++ {
				if _, err := collection.Add(fruit{Name: "test" + strconv.Itoa(number), Count: number}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkWriteParallel(b *testing.B) {
	const maximumWriters = 2000
	for name, config := range configurations {
		b.Run(name, func(b *testing.B) {
			collection := open(b, config).Collection("Fruits")
			b.ReportAllocs()
			var writers sync.WaitGroup
			slots := make(chan struct{}, maximumWriters)
			for number := 0; b.Loop(); number++ {
				slots <- struct{}{}
				writers.Go(func() {
					defer func() { <-slots }()
					if _, err := collection.Add(fruit{Name: "test" + strconv.Itoa(number), Count: number}); err != nil {
						b.Error(err)
					}
				})
			}
			writers.Wait()
		})
	}
}
