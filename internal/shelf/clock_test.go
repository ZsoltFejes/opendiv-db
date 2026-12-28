package shelf

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
)

func TestClockSetBack(t *testing.T) {
	s, err := Open(simulated.New(rand.New(rand.NewPCG(1, 1))), "Orders", Settings{Keys: encryption.Plain{}})
	if err != nil {
		t.Fatal(err)
	}
	earlier := time.Now().Add(time.Hour).UTC()
	s.lastTime = earlier // as if the clock had shown an hour more
	if written, err := s.Write("apple", []byte("1")); err != nil || written.Before(earlier) {
		t.Errorf("Write returned %v, %v, want no time before %v", written, err, earlier)
	}
}
