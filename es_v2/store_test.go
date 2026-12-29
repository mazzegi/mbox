package esv2

import (
	"errors"
	"testing"

	"github.com/mazzegi/mbox/testx"
)

func TestExpectedVersionError(t *testing.T) {
	tx := testx.NewTx(t)
	everr := newExpectedVersionError(1200, 1198)
	tx.Assert(errors.Is(everr, ErrExpectedVersion))
}
