package cache_test

import (
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/cache"
)

func expectValue(t *testing.T, values *cache.Cache[int], key string, want int) {
	t.Helper()
	if got, found := values.Get(key); !found || got != want {
		t.Errorf("Get(%q) returned %d, %t, want %d", key, got, found, want)
	}
}

func expectMissing(t *testing.T, values *cache.Cache[int], key string) {
	t.Helper()
	if got, found := values.Get(key); found {
		t.Errorf("Get(%q) returned %d, want nothing", key, got)
	}
}

func TestGetReturnsLatestValue(t *testing.T) {
	values := cache.New[int](10, time.Minute)
	expectMissing(t, values, "a")
	values.Put("a", 1)
	values.Put("a", 2)
	expectValue(t, values, "a", 2)
	values.Remove("a")
	values.Remove("never stored")
	expectMissing(t, values, "a")
}

func TestLimitDropsLeastRecentlyUsed(t *testing.T) {
	values := cache.New[int](2, time.Minute)
	values.Put("a", 1)
	values.Put("b", 2)
	expectValue(t, values, "a", 1)
	values.Put("c", 3)
	expectMissing(t, values, "b")
	expectValue(t, values, "a", 1)
	expectValue(t, values, "c", 3)
}

func TestReplacingValueKeepsOthers(t *testing.T) {
	values := cache.New[int](2, time.Minute)
	values.Put("a", 1)
	values.Put("b", 2)
	values.Put("b", 3)
	expectValue(t, values, "a", 1)
	expectValue(t, values, "b", 3)
}

func TestValuesExpireAfterLastUse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		values := cache.New[int](10, 500*time.Millisecond)
		values.Put("used", 1)
		values.Put("unused", 2)
		time.Sleep(400 * time.Millisecond)
		expectValue(t, values, "used", 1)
		time.Sleep(400 * time.Millisecond)
		expectValue(t, values, "used", 1)
		expectMissing(t, values, "unused")
		time.Sleep(500 * time.Millisecond)
		expectMissing(t, values, "used")
	})
}

func TestExpiredValuesFreeSpace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		values := cache.New[int](100, time.Second)
		for number := range 50 {
			values.Put(strconv.Itoa(number), number)
		}
		time.Sleep(time.Second)
		values.Put("new", 1)
		if got := values.Len(); got != 1 {
			t.Errorf("Len returned %d, want 1", got)
		}
	})
}

func TestConcurrentUse(t *testing.T) {
	values := cache.New[int](8, time.Minute)
	var workers sync.WaitGroup
	for worker := range 8 {
		workers.Go(func() {
			for number := range 2000 {
				key := strconv.Itoa((number + worker) % 16)
				values.Put(key, number)
				values.Get(key)
				values.Remove(strconv.Itoa(number % 16))
			}
		})
	}
	workers.Wait()
	if got := values.Len(); got > 8 {
		t.Errorf("Len returned %d, want at most 8", got)
	}
}
