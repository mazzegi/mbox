package esv2

import (
	"testing"

	"github.com/mazzegi/mbox/testx"
)

func TestMeta(t *testing.T) {
	tx := testx.NewTx(t)

	// SIMPLE ADD
	{
		md := MetaData{}
		md.Add("foo", 42)
		v, ok := md["foo"]
		tx.Assert(ok)
		tx.AssertEqual(42, v)

		u := md.User()
		tx.AssertEqual("", u)
	}

	// USER META 1
	{
		md := UserMeta("acme")
		v, ok := md["user"]
		tx.Assert(ok)
		tx.AssertEqual("acme", v)

		u := md.User()
		tx.AssertEqual("acme", u)
	}
}
