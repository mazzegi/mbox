package esv2

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/mazzegi/mbox/query"
)

type LimitOffset struct {
	Limit  uint64
	Offset uint64
}

type StreamID string

const (
	StreamIDAll StreamID = "$all"
)

var (
	ErrExpectedVersion = fmt.Errorf("expected-version-error")
)

func newExpectedVersionError(exp, curr uint64) error {
	return fmt.Errorf("expect %d, current %d: %w", exp, curr, ErrExpectedVersion)
}

func (sid StreamID) IsAll() bool {
	return sid == StreamIDAll
}

type QueryParams struct {
	StreamID string
	ToDate   time.Time
	Type     string
	SortASC  bool
}

type Snapshot struct {
	Scope      string
	Key        string
	ModifiedOn time.Time
	Data       json.RawMessage
}

type RawEventWithSnapshot struct {
	Event    RawEvent
	Snapshot Snapshot
}

type Store interface {
	StreamVersion(streamID StreamID) uint64
	StoreVersion() uint64

	AppendToStream(streamID StreamID, expectedVersion uint64, events ...RawEvent) error
	Append(events ...RawEvent) error

	AppendToStreamWithSnapshots(streamID StreamID, expectedVersion uint64, events ...RawEventWithSnapshot) error
	AppendWithSnapshots(events ...RawEventWithSnapshot) error

	LoadSlice(streamID StreamID, lo LimitOffset) (RawEvents, error)
	LoadSliceUntil(streamID StreamID, lo LimitOffset, until time.Time) (RawEvents, error)
	LoadSliceDescending(streamID StreamID, lo LimitOffset) (RawEvents, error)
	LoadSliceFromVersion(streamID StreamID, version uint64, lo LimitOffset) (RawEvents, error)

	Find(id string) (RawEvent, query.Found, error)
	FindSnapshot(scope, key string) (Snapshot, query.Found, error)

	Query(params QueryParams, lo LimitOffset) (RawEvents, error)
	QueryWithTypePrefix(prefix string, params QueryParams, lo LimitOffset) (RawEvents, error)

	PurgeBefore(t time.Time) (numDeleted int, err error)
	AllStreamIDs() ([]StreamID, error)

	LoadLatestFromAll() (RawEvents, error)
	LoadLatestFrom(streamIDs []string) (RawEvents, error)
}
