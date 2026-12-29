package esv2

import (
	"maps"
	"time"
)

type (
	DomainEvent interface {
		ID() string
		OccurredOn() time.Time
		Meta() MetaData
	}

	DomainEvents      []DomainEvent
	DomainEventStream chan DomainEvent
)

type Base struct {
	EvtID         string    `json:"id"`
	EvtOccurredOn time.Time `json:"occurred-on"`
	MetaData      MetaData  `json:"meta"`
}

func MakeBase() Base {
	return MakeBaseWithMeta(MetaData{})
}

func MakeBaseV7() Base {
	return MakeBaseV7WithMeta(MetaData{})
}

func MakeBaseWithMeta(meta MetaData) Base {
	return Base{
		EvtID:         MakeID(),
		EvtOccurredOn: time.Now().UTC(),
		MetaData:      meta,
	}
}

func MakeBaseV7WithMeta(meta MetaData) Base {
	return Base{
		EvtID:         MakeIDV7(),
		EvtOccurredOn: time.Now().UTC(),
		MetaData:      meta,
	}
}

func (e Base) ID() string {
	return e.EvtID
}

func (e Base) OccurredOn() time.Time {
	return e.EvtOccurredOn
}

func (e Base) Meta() MetaData {
	return e.MetaData
}

func WithMeta(e DomainEvent, meta MetaData) {
	maps.Copy(e.Meta(), meta)
}
