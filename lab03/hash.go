package main

import (
	"crypto/sha1"
	"math/big"
)

var two = big.NewInt(2)
var hashMod = new(big.Int).Exp(two, big.NewInt(m), nil)

// hashString returns SHA-1 as a 160-bit integer.
func hashString(input string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(input))
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

// jump returns (id + 2^(fingerEntry-1)) mod 2^m, i.e. the start of finger[fingerEntry].
func jump(id *big.Int, fingerEntry int) *big.Int {
	fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
	jump := new(big.Int).Exp(two, fingerEntryMinus1, nil)
	sum := new(big.Int).Add(id, jump)
	return new(big.Int).Mod(sum, hashMod)
}

// between reports whether value is in (start, end] if inclusive, else (start, end),
// taking wrap-around on the ring into account.
func between(value, start, end *big.Int, inclusive bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
	}
	return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
}