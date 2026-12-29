package esv2

import (
	"testing"

	"github.com/mazzegi/mbox/testx"
)

type TestEvent struct {
	Base
	Value string `json:"value"`
}

func TestDomainEventMeta(t *testing.T) {
	tx := testx.NewTx(t)
	e := TestEvent{
		Base:  MakeBase(),
		Value: "foo",
	}
	e.Base.MetaData["initial"] = "start"
	WithMeta(e, UserMeta("acme"))

	u, ok := e.MetaData["user"]
	tx.Assert(ok)
	tx.AssertEqual("acme", u)

	in, ok := e.MetaData["initial"]
	tx.Assert(ok)
	tx.AssertEqual("start", in)
}

func TestEmbeddingBaseMakesEvent(t *testing.T) {
	tx := testx.NewTx(t)
	e := TestEvent{}
	_, ok := any(e).(DomainEvent)
	tx.Assert(ok)
}
