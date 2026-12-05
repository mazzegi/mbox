package syncx

import (
	"testing"

	"github.com/mazzegi/mbox/testx"
)

func TestValue(t *testing.T) {
	tx := testx.NewTx(t)
	type testType struct {
		n int
		s string
	}

	tt := testType{
		n: 1,
		s: "one",
	}
	val := NewValue[testType]().Set(tt)
	tx.AssertEqual(tt, val.Get())

	tt.n = 2
	tt.s = "two"
	val.Set(tt)
	tx.AssertEqual(tt, val.Get())
}
