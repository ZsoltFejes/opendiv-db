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
			b.ResetTimer()
			var writers sync.WaitGroup
			slots := make(chan struct{}, maximumWriters)
			// Not b.Loop, because it stops the clock before the last writers have finished.
			for number := range b.N {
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
