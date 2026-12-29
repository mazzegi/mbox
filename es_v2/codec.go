package esv2

import (
	"encoding/json"
	"fmt"
	"reflect"
)

type domainType[T DomainEvent] struct {
	Name string
}

func (dt domainType[T]) Decode(bs []byte) (DomainEvent, error) {
	var t T
	err := json.Unmarshal(bs, &t)
	if err != nil {
		return nil, fmt.Errorf("json.unmarshal: %w", err)
	}
	return t, nil
}

func (dt domainType[T]) Is(rt reflect.Type) bool {
	return reflect.TypeFor[T]() == rt
}

type typeCodec interface {
	Decode(bs []byte) (DomainEvent, error)
	Is(rt reflect.Type) bool
}

type Codec struct {
	registry map[string]typeCodec
}

func NewCodec() *Codec {
	return &Codec{
		registry: map[string]typeCodec{},
	}
}

func (codec *Codec) Register[T DomainEvent](typeName string) {
	codec.registry[typeName] = domainType[T]{typeName}
}

func (codec *Codec) lookupTypeName[T DomainEvent]() (string, bool) {
	rt := reflect.TypeFor[T]()
	for typeName, tc := range codec.registry {
		if tc.Is(rt) {
			return typeName, true
		}
	}
	return "", false
}

func (codec *Codec) ContainsEventType[T DomainEvent]() bool {
	rt := reflect.TypeFor[T]()
	for _, tc := range codec.registry {
		if tc.Is(rt) {
			return true
		}
	}
	return false
}

func (codec *Codec) ContainsTypeName(typeName string) bool {
	_, contains := codec.registry[typeName]
	return contains
}

func (codec *Codec) Encode[T DomainEvent](v T) (RawEvent, error) {
	re := RawEvent{}
	typeName, contains := codec.lookupTypeName[T]()
	if !contains {
		return re, fmt.Errorf("codec-encode: (%s) is not registered", reflect.TypeOf(v).Name())
	}
	eventID := v.ID()
	if eventID == "" {
		eventID = MakeID()
	}
	bData, err := json.Marshal(v)
	if err != nil {
		return re, err
	}
	re.ID = eventID
	re.OccurredOn = v.OccurredOn()
	re.Type = typeName
	re.Data = json.RawMessage(bData)
	return re, nil
}

func (codec *Codec) Decode(re RawEvent) (DomainEvent, error) {
	tc, contains := codec.registry[re.Type]
	if !contains {
		return nil, fmt.Errorf("codec-decode: (%s) is not registered", re.Type)
	}
	return tc.Decode(re.Data)
}
