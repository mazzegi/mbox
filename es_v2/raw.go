package esv2

import (
	"encoding/json"
	"time"
	"uuid"
)

func MakeID() string {
	return uuid.NewV4().String()
}

func MakeIDV7() string {
	return uuid.NewV7().String()
}

type RawEvent struct {
	ID          string          `json:"id,omitempty"`          // the unique id of the event
	StoreIndex  uint64          `json:"store_index"`           // the index of the event within the whole store
	StreamID    string          `json:"stream_id,omitempty"`   // the id of the current stream
	StreamIndex uint64          `json:"stream_index"`          // the index of the event within the current stream
	RecordedOn  time.Time       `json:"recorded_on,omitempty"` // the time the event was first recorded
	OccurredOn  time.Time       `json:"occurred_on,omitempty"` // the time the event occurred
	Type        string          `json:"type"`                  // the type of the domain event
	Data        json.RawMessage `json:"data,omitempty"`        // the data of the domain event
}

type (
	RawEvents       []RawEvent
	RawEventStream  chan RawEvent
	RawEventsStream chan RawEvents
)
