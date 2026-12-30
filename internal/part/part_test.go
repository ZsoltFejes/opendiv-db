package part

import (
	"fmt"
	"math"
	"testing"
)

func TestHash(t *testing.T) {
	// The first bytes of the SHA-256 hash of "abc", as published by NIST.
	if got := Hash("abc"); got != 0xba7816bf8f01cfea {
		t.Errorf("Hash returned %x", got)
	}
}

func TestHalvesShareEverything(t *testing.T) {
	for number := range 10_000 {
		hash := Hash(fmt.Sprint(number))
		whole := Part{}
		for depth := range 64 {
			if !whole.Covers(hash) {
				t.Fatalf("depth %d: the part does not cover %x", depth, hash)
			}
			first, second := whole.Halves()
			if first.Covers(hash) == second.Covers(hash) {
				t.Fatalf("depth %d: %x is in both halves or in none", depth, hash)
			}
			if whole = first; second.Covers(hash) {
				whole = second
			}
		}
		if first, last := whole.Range(); whole.Depth != 64 || first != hash || last != hash {
			t.Fatalf("the smallest part of %x is %+v from %x to %x", hash, whole, first, last)
		}
	}
}

func TestRange(t *testing.T) {
	if first, last := (Part{}).Range(); first != 0 || last != math.MaxUint64 {
		t.Errorf("everything is from %x to %x", first, last)
	}
	half, other := (Part{Depth: 3, Prefix: 0b101}).Halves()
	first, middle := half.Range()
	next, last := other.Range()
	if first != 0b101<<61 || next != middle+1 || last != 0b110<<61-1 {
		t.Errorf("the halves are from %x to %x and from %x to %x", first, middle, next, last)
	}
}
