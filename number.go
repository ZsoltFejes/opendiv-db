package opendivdb

import (
	"cmp"
	"errors"
	"math"
	"math/big"
	"reflect"
	"strconv"
)

// exactPrecision is the number of bits used to compare numbers without rounding them to float64. The largest integers
// need 64; the rest is for digits after the decimal point in the field.
const exactPrecision = 512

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
	exact, _, err := big.ParseFloat(field, 10, exactPrecision, big.ToNearestEven)
	if err != nil {
		return big.NewFloat(rounded)
	}
	return exact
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
