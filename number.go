package opendivdb

import (
	"cmp"
	"errors"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
)

// exactPrecision is the number of bits used to compare numbers without rounding them to float64. The largest integers
// need 64; the rest is for digits after the decimal point in the field.
const exactPrecision = 512

// maximumDigits is how many digits of a number are read. big.ParseFloat needs four times as long for twice as many, which
// would be minutes for a number that fills a large document. Numbers that differ within exactPrecision do so much earlier,
// and every float64 can be written out in full.
const maximumDigits = 800

// number is a number to compare fields to.
type number struct {
	rounded float64
	exact   *big.Float // nil if the number is a float, which is compared as such
}

// newNumber returns false if value is not a number.
func newNumber(value reflect.Value) (number, bool) {
	switch {
	case value.CanInt():
		return number{rounded: float64(value.Int()), exact: new(big.Float).SetInt64(value.Int())}, true
	case value.CanUint():
		return number{rounded: float64(value.Uint()), exact: new(big.Float).SetUint64(value.Uint())}, true
	case value.CanFloat() && !math.IsNaN(value.Float()):
		// A float32 becomes the float64 with the same shortest text, because that text is what it is stored as.
		text := strconv.FormatFloat(value.Float(), 'g', -1, value.Type().Bits())
		rounded, err := strconv.ParseFloat(text, 64)
		return number{rounded: rounded}, err == nil
	}
	return number{}, false
}

// roundedNumber returns field, a JSON value, as a float64, and false if it is not a number. A number out of range becomes
// infinite or zero, which has the right order.
func roundedNumber(field string) (float64, bool) {
	rounded, err := strconv.ParseFloat(field, 64)
	return rounded, err == nil || errors.Is(err, strconv.ErrRange)
}

// exactNumber returns field without the rounding. If its exponent is too large or too small for big.Float, it returns
// rounded, the result of roundedNumber, which is infinite or zero then.
func exactNumber(field string, rounded float64) *big.Float {
	exact, _, err := big.ParseFloat(shortenNumber(field), 10, exactPrecision, big.ToNearestEven)
	if err != nil {
		return big.NewFloat(rounded)
	}
	return exact
}

// shortenNumber returns field, a number in JSON, without the zeros at its ends and with a single 1 in the place of all
// digits after maximumDigits, so that it still differs from the number that ends there.
func shortenNumber(field string) string {
	if len(field) <= maximumDigits {
		return field
	}
	sign := ""
	if field[0] == '-' {
		sign, field = field[:1], field[1:]
	}
	exponent := int64(0)
	if position := strings.IndexAny(field, "eE"); position >= 0 {
		written, err := strconv.ParseInt(field[position+1:], 10, 64)
		if err != nil {
			return "1" + field[position:] // big.ParseFloat refuses the exponent, but only after it has read all digits.
		}
		field, exponent = field[:position], written
	}
	integer, fraction, _ := strings.Cut(field, ".")
	exponent -= int64(len(fraction))
	digits := strings.TrimLeft(integer+fraction, "0")
	exponent += int64(len(digits))
	digits = strings.TrimRight(digits, "0")
	if len(digits) > maximumDigits {
		digits = digits[:maximumDigits] + "1"
	}
	exponent -= int64(len(digits))
	// The zero in front is for a number that has no other digits.
	return sign + "0" + digits + "e" + strconv.FormatInt(exponent, 10)
}

// compareNumber returns the order of field, a JSON value, and value like cmp.Compare. It returns false if field is not a
// number.
func compareNumber(field string, value number) (int, bool) {
	rounded, valid := roundedNumber(field)
	if !valid {
		return 0, false
	}
	comparison := cmp.Compare(rounded, value.rounded)
	if comparison != 0 || value.exact == nil {
		return comparison, true
	}
	// Rounding can make different large integers equal, so they are compared again without it.
	return exactNumber(field, rounded).Cmp(value.exact), true
}
