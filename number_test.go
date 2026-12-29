package opendivdb

import (
	"fmt"
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// fullyRead reads all digits of a number, which takes minutes for the longest ones.
func fullyRead(t testing.TB, field string) *big.Float {
	t.Helper()
	exact, _, err := big.ParseFloat(field, 10, exactPrecision, big.ToNearestEven)
	if err != nil {
		rounded, valid := roundedNumber(field)
		if !valid {
			t.Fatalf("%q is no number", field)
		}
		return big.NewFloat(rounded)
	}
	return exact
}

func exactOf(t testing.TB, field string) *big.Float {
	t.Helper()
	rounded, valid := roundedNumber(field)
	if !valid {
		t.Fatalf("%q is no number", field)
	}
	return exactNumber(field, rounded)
}

func shortened(field string) string {
	if len(field) > 60 {
		return fmt.Sprintf("%s...%s (%d bytes)", field[:30], field[len(field)-30:], len(field))
	}
	return field
}

func randomDigits(random *rand.Rand, count int) string {
	digits := make([]byte, count)
	for index := range digits {
		digits[index] = byte('0' + random.IntN(10))
	}
	return string(digits)
}

// randomNumber returns a number in JSON, often with more digits than are read, and often with zeros on either side.
func randomNumber(random *rand.Rand) string {
	part := func() string {
		length := []int{0, 1, 5, 30, 200, maximumDigits - 1, maximumDigits, maximumDigits + 1, 3 * maximumDigits}[random.IntN(9)]
		switch random.IntN(4) {
		case 0:
			return strings.Repeat("0", length)
		case 1:
			return strings.Repeat("9", length)
		}
		return randomDigits(random, length)
	}
	number := strings.TrimLeft(part()+part(), "0")
	if number == "" {
		number = "0"
	}
	if fraction := part() + part(); fraction != "" && random.IntN(3) > 0 {
		number += "." + fraction
	}
	switch random.IntN(6) {
	case 0:
		number += fmt.Sprintf("e%d", random.IntN(8000)-4000)
	case 1:
		number += fmt.Sprintf("E+00%d", random.IntN(40))
	case 2:
		number += []string{"e2147483647", "e-2147483648", "e9223372036854775807", "e-9223372036854775808", "e99999999999999999999", "e-99999999999999999999"}[random.IntN(6)]
	}
	if random.IntN(3) == 0 {
		number = "-" + number
	}
	return number
}

func TestLongNumbersKeepTheirValue(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for range 20_000 {
		field := randomNumber(random)
		if got, want := exactOf(t, field), fullyRead(t, field); got.Cmp(want) != 0 {
			t.Fatalf("%s became %g, want %g", shortened(field), got, want)
		}
	}
}

func TestLongNumbersNextToEachOther(t *testing.T) {
	zeros := strings.Repeat("0", 3*maximumDigits)
	digits := strings.Repeat("7", maximumDigits)
	for _, pair := range [][2]string{
		{"1", "1." + zeros},
		{"1e2400", "1" + zeros},
		{"1e-2401", "0." + zeros + "1"},
		{"1", "0." + zeros + "1e2401"},
		{"-5", "-5." + zeros + "e0"},
		{"1", "1." + zeros + "1"}, // Further digits than exactPrecision has are not told apart.
		{"0", "0." + zeros + "e5"},
		{digits + "." + zeros, digits},
	} {
		first, second := exactOf(t, pair[0]), exactOf(t, pair[1])
		if first.Cmp(second) != 0 {
			t.Errorf("%s and %s are different", shortened(pair[0]), shortened(pair[1]))
		}
	}
}

// TestLongNumberExactlyBetweenTwo has a number that is as far from the next smaller number of exactPrecision bits as from
// the next larger one, so that a digit far behind it decides.
func TestLongNumberExactlyBetweenTwo(t *testing.T) {
	between := new(big.Int).Lsh(big.NewInt(1), exactPrecision)
	between.Add(between, big.NewInt(1))
	between.Lsh(between, 1500)
	fraction := strings.Repeat("0", 240)
	for _, field := range []string{between.String() + "." + fraction, between.String() + "." + fraction + "1"} {
		if len(field) <= maximumDigits {
			t.Fatalf("a number with %d bytes is read completely", len(field))
		}
		if got, want := exactOf(t, field), fullyRead(t, field); got.Cmp(want) != 0 {
			t.Errorf("%s became %g, want %g", shortened(field), got, want)
		}
	}
}

func TestLongNumbersAreReadQuickly(t *testing.T) {
	for _, field := range []string{
		strings.Repeat("7", 4<<20), "1." + strings.Repeat("0", 4<<20), "0." + strings.Repeat("0", 4<<20) + "1", "1e" + strings.Repeat("0", 4<<20) + "1",
		strings.Repeat("7", 4<<20) + "e99999999999999999999",
	} {
		started := time.Now()
		exactOf(t, field)
		// Reading all digits takes more than 10 seconds.
		if duration := time.Since(started); duration > 3*time.Second {
			t.Errorf("reading %s took %v", shortened(field), duration)
		}
	}
}
