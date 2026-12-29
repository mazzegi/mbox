package esv2

import (
	"encoding/json"
	"testing"

	"github.com/mazzegi/mbox/testx"
)

type TestCodecEvent1 struct {
	Base
	Value string `json:"value"`
}

type TestCodecEvent2 struct {
	Base
	Message string `json:"message"`
}

type TestCodecEvent3 struct {
	Base
	Message string `json:"message"`
}

func TestCodecEncodeDecode(t *testing.T) {
	tx := testx.NewTx(t)
	codec := NewCodec()
	codec.Register[TestCodecEvent1]("event_1")

	// encode registered type
	e1i := TestCodecEvent1{
		Base:  MakeBaseV7(),
		Value: "1",
	}
	wantData, err := json.Marshal(e1i)
	tx.AssertNoErr(err)
	re, err := codec.Encode(e1i)
	tx.AssertNoErr(err)
	tx.AssertEqual(RawEvent{
		ID:         e1i.EvtID,
		OccurredOn: e1i.EvtOccurredOn,
		Type:       "event_1",
		Data:       wantData,
	}, re)

	// now decode
	de, err := codec.Decode(re)
	tx.AssertNoErr(err)
	tx.AssertEqual(e1i, de)

	//
	reUnreg := re
	reUnreg.Type = "event_2"
	_, err = codec.Decode(reUnreg)
	tx.AssertErr(err)

	// encode unregistered type
	e2i := TestCodecEvent2{
		Base:    MakeBaseV7(),
		Message: "one",
	}
	_, err = codec.Encode(e2i)
	tx.AssertErr(err)
}

func TestCodecUnionEncodeDecode(t *testing.T) {
	tx := testx.NewTx(t)

	codec1 := NewCodec()
	codec1.Register[TestCodecEvent1]("event_1")

	codec2 := NewCodec()
	codec2.Register[TestCodecEvent2]("event_2")

	codec := NewCodecUnion(codec1, codec2)

	// encode registered type
	e1i := TestCodecEvent1{
		Base:  MakeBaseV7(),
		Value: "1",
	}
	wantData, err := json.Marshal(e1i)
	tx.AssertNoErr(err)
	re, err := codec.Encode(e1i)
	tx.AssertNoErr(err)
	tx.AssertEqual(RawEvent{
		ID:         e1i.EvtID,
		OccurredOn: e1i.EvtOccurredOn,
		Type:       "event_1",
		Data:       wantData,
	}, re)

	// now decode
	de, err := codec.Decode(re)
	tx.AssertNoErr(err)
	tx.AssertEqual(e1i, de)

	// encode registered type
	e2i := TestCodecEvent2{
		Base:    MakeBaseV7(),
		Message: "two",
	}
	wantData2, err := json.Marshal(e2i)
	tx.AssertNoErr(err)
	re2, err := codec.Encode(e2i)
	tx.AssertNoErr(err)
	tx.AssertEqual(RawEvent{
		ID:         e2i.EvtID,
		OccurredOn: e2i.EvtOccurredOn,
		Type:       "event_2",
		Data:       wantData2,
	}, re2)

	// now decode
	de2, err := codec.Decode(re2)
	tx.AssertNoErr(err)
	tx.AssertEqual(e2i, de2)

	//
	reUnreg := re
	reUnreg.Type = "event_3"
	_, err = codec.Decode(reUnreg)
	tx.AssertErr(err)

	// encode unregistered type
	e3i := TestCodecEvent3{
		Base:    MakeBaseV7(),
		Message: "one",
	}
	_, err = codec.Encode(e3i)
	tx.AssertErr(err)
}
