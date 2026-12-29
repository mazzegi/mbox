package entity_v4

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	esv2 "github.com/mazzegi/mbox/es_v2"
	"github.com/mazzegi/mbox/makex"
	"github.com/mazzegi/mbox/query"
	"github.com/mazzegi/mbox/urn"
	"github.com/r3labs/diff/v3"
)

// go with
// :https://github.com/wI2L/jsondiff
// :https://github.com/evanphx/json-patch

type Entity interface {
	EntityID() string
}

type Created[T Entity] struct {
	esv2.Base
	Entity T `json:"entity"`
}

type Deleted[T Entity] struct {
	esv2.Base
	EntityID string `json:"entity_id"`
}

type Changed[T Entity] struct {
	esv2.Base
	EntityID  string         `json:"entity_id"`
	Changelog diff.Changelog `json:"changelog"`
}

// when the entity model changes, replaced is used
type Replaced[T Entity] struct {
	esv2.Base
	Entity T `json:"entity"`
}

type UpdateAction string

const (
	UpdateActionNone    UpdateAction = "none"
	UpdateActionCreate  UpdateAction = "create"
	UpdateActionChange  UpdateAction = "change"
	UpdateActionDelete  UpdateAction = "delete"
	UpdateActionReplace UpdateAction = "replace"
)

type UpdateResult struct {
	ID           string
	Action       UpdateAction
	Diff         diff.Changelog
	Version      uint64
	StoreVersion uint64
}

type Blob[T Entity] struct {
	EntityID      string `json:"entity_id"`
	StreamID      string `json:"stream_id"`
	StreamVersion uint64 `json:"stream_version"`
	Deleted       bool   `json:"deleted"`
	Data          T      `json:"data"`
}

//

func NewStore[T Entity](prefix string, events esv2.Store) *Store[T] {
	codec := esv2.NewCodec()
	codec.Register[Created[T]](urn.Make(prefix, "created").String())
	codec.Register[Deleted[T]](urn.Make(prefix, "deleted").String())
	codec.Register[Changed[T]](urn.Make(prefix, "changed").String())
	codec.Register[Replaced[T]](urn.Make(prefix, "replaced").String())

	return &Store[T]{
		prefix: prefix,
		events: events,
		codec:  codec,
	}
}

type Store[T Entity] struct {
	prefix  string
	events  esv2.Store
	codec   *esv2.Codec
	writeMx sync.Mutex
}

func (s *Store[T]) Codec() *esv2.Codec {
	return s.codec
}

func (s *Store[T]) StreamID(entityID string) esv2.StreamID {
	return esv2.StreamID(urn.Make(s.prefix, entityID).String())
}

func (s *Store[T]) EntityID(streamID esv2.StreamID) string {
	return strings.TrimPrefix(string(streamID), s.prefix+":")
}

func (s *Store[T]) StoreVersion() uint64 {
	return s.events.StoreVersion()
}

func (s *Store[T]) makeSnapshot(ent T, ver uint64, deleted bool) (esv2.Snapshot, error) {
	bl := Blob[T]{
		EntityID:      ent.EntityID(),
		StreamID:      string(s.StreamID(ent.EntityID())),
		StreamVersion: ver,
		Deleted:       deleted,
		Data:          ent,
	}
	blData, err := json.Marshal(bl)
	if err != nil {
		return esv2.Snapshot{}, fmt.Errorf("json.marshal blob: %w", err)
	}
	snap := esv2.Snapshot{
		Scope:      s.prefix,
		Key:        bl.EntityID,
		ModifiedOn: time.Now().UTC(),
		Data:       blData,
	}
	return snap, nil
}

func (s *Store[T]) Load(entityID string) (T, query.Found, error) {
	bl, found, err := s.LoadBlob(entityID)
	if err != nil {
		return makex.ZeroOf[T](), false, fmt.Errorf("events.load_blob: %w", err)
	}
	if !bool(found) || bl.Deleted {
		return makex.ZeroOf[T](), false, nil
	}
	return bl.Data, true, nil
}

func (s *Store[T]) LoadBlob(entityID string) (Blob[T], query.Found, error) {
	snap, found, err := s.events.FindSnapshot(s.prefix, entityID)
	if err != nil {
		return makex.ZeroOf[Blob[T]](), false, fmt.Errorf("events.find_snapshot: %w", err)
	}
	if !found {
		return makex.ZeroOf[Blob[T]](), false, nil
	}
	var bl Blob[T]
	err = json.Unmarshal(snap.Data, &bl)
	if err != nil {
		return makex.ZeroOf[Blob[T]](), false, fmt.Errorf("json.unmarshal snaphot data: %w", err)
	}
	return bl, true, nil
}

func (s *Store[T]) Diff(old, new T) (diff.Changelog, error) {
	cl, err := diff.Diff(old, new)
	if err != nil {
		return nil, fmt.Errorf("diff: %w", err)
	}
	return cl, nil
}

func (s *Store[T]) Save(ent T, meta esv2.MetaData) (UpdateResult, error) {
	s.writeMx.Lock()
	defer s.writeMx.Unlock()

	entityID := ent.EntityID()
	bl, found, err := s.LoadBlob(entityID)
	switch {
	case bl.Deleted:
		// reincarnated !!
		return s.replace(ent, bl.StreamVersion, meta)

	case !bool(found) || bl.StreamVersion == 0:
		return s.create(ent, meta)

	case err != nil:
		return UpdateResult{}, fmt.Errorf("load %q: %w", entityID, err)
	}
	return s.update(ent, bl.Data, bl.StreamVersion, meta)
}

func (s *Store[T]) update(newEnt T, oldEnt T, ver uint64, meta esv2.MetaData) (UpdateResult, error) {
	entityID := oldEnt.EntityID()
	newEntityID := newEnt.EntityID()
	if entityID != newEntityID {
		return UpdateResult{}, fmt.Errorf("old and new have different ids: old=%q; new=%q", entityID, newEntityID)
	}
	changelog, err := diff.Diff(oldEnt, newEnt)
	if err != nil {
		// diff failed, this may happen due to model changes - try to replace existing entity
		return s.replace(newEnt, ver, meta)
	}
	if len(changelog) == 0 {
		//-- entity may not have changed but maybe deleted and created - check this
		return UpdateResult{
			ID:           entityID,
			Action:       UpdateActionNone,
			Version:      ver,
			StoreVersion: s.events.StoreVersion(),
		}, nil
	}

	e := Changed[T]{
		Base:      esv2.MakeBaseWithMeta(meta),
		EntityID:  entityID,
		Changelog: changelog,
	}
	esv2.WithMeta(e, meta)

	re, err := s.codec.Encode(e)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("encode changed event: %w", err)
	}
	newVersion := ver + 1
	snap, err := s.makeSnapshot(newEnt, newVersion, false)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("make snapshot: %w", err)
	}
	err = s.events.AppendToStreamWithSnapshots(s.StreamID(entityID), ver, esv2.RawEventWithSnapshot{
		Event:    re,
		Snapshot: snap,
	})
	if err != nil {
		return UpdateResult{}, fmt.Errorf("append changed event: %w", err)
	}
	return UpdateResult{
		ID:           entityID,
		Action:       UpdateActionChange,
		Diff:         changelog,
		Version:      newVersion,
		StoreVersion: s.events.StoreVersion(),
	}, nil
}

func (s *Store[T]) Delete(entityID string, meta esv2.MetaData) (UpdateResult, error) {
	s.writeMx.Lock()
	defer s.writeMx.Unlock()

	bl, found, err := s.LoadBlob(entityID)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("load_blob %q: %w", entityID, err)
	}
	if !found {
		return UpdateResult{}, fmt.Errorf("no such entity %q", entityID)
	}
	if bl.Deleted {
		return UpdateResult{}, fmt.Errorf("entity %q is already deleted", entityID)
	}
	//
	e := Deleted[T]{
		Base:     esv2.MakeBaseWithMeta(meta),
		EntityID: entityID,
	}
	re, err := s.codec.Encode(e)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("encode delete event: %w", err)
	}

	expVer := bl.StreamVersion
	snap, err := s.makeSnapshot(bl.Data, bl.StreamVersion+1, true)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("make_snapshot: %w", err)
	}

	err = s.events.AppendToStreamWithSnapshots(s.StreamID(entityID), expVer, esv2.RawEventWithSnapshot{
		Event:    re,
		Snapshot: snap,
	})
	if err != nil {
		return UpdateResult{}, fmt.Errorf("append delete event: %w", err)
	}
	return UpdateResult{
		ID:           entityID,
		Action:       UpdateActionDelete,
		Version:      bl.StreamVersion,
		StoreVersion: s.events.StoreVersion(),
	}, nil
}

func (s *Store[T]) create(ent T, meta esv2.MetaData) (UpdateResult, error) {
	e := Created[T]{
		Base:   esv2.MakeBaseWithMeta(meta),
		Entity: ent,
	}
	re, err := s.codec.Encode(e)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("encode created event: %w", err)
	}
	entityID := ent.EntityID()
	snap, err := s.makeSnapshot(ent, 1, false)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("make_snapshot: %w", err)
	}
	err = s.events.AppendToStreamWithSnapshots(s.StreamID(entityID), 0, esv2.RawEventWithSnapshot{
		Event:    re,
		Snapshot: snap,
	})
	if err != nil {
		return UpdateResult{}, fmt.Errorf("append created event: %w", err)
	}
	return UpdateResult{
		ID:           entityID,
		Action:       UpdateActionCreate,
		Version:      1,
		StoreVersion: s.events.StoreVersion(),
	}, nil
}

func (s *Store[T]) replace(ent T, ver uint64, meta esv2.MetaData) (UpdateResult, error) {
	e := Replaced[T]{
		Base:   esv2.MakeBaseWithMeta(meta),
		Entity: ent,
	}
	re, err := s.codec.Encode(e)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("encode replaced event: %w", err)
	}
	entityID := ent.EntityID()
	newVer := ver + 1
	snap, err := s.makeSnapshot(ent, newVer, false)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("make_snapshot: %w", err)
	}
	err = s.events.AppendToStreamWithSnapshots(s.StreamID(entityID), ver, esv2.RawEventWithSnapshot{
		Event:    re,
		Snapshot: snap,
	})
	if err != nil {
		return UpdateResult{}, fmt.Errorf("append replaced event: %w", err)
	}
	return UpdateResult{
		ID:           entityID,
		Action:       UpdateActionReplace,
		Version:      newVer,
		StoreVersion: s.events.StoreVersion(),
	}, nil
}

type EntityPage[T Entity] struct {
	Entities []T
	Error    error
	Idx      int
}

func (s *Store[T]) Query(params esv2.QueryParams, lo esv2.LimitOffset) (esv2.RawEvents, error) {
	return s.events.QueryWithTypePrefix(s.prefix, params, lo)
}

func (s *Store[T]) EventsSince(ver uint64, limit int) (esv2.RawEvents, error) {
	rawEs, err := s.events.LoadSlice(esv2.StreamIDAll, esv2.LimitOffset{Offset: ver, Limit: uint64(limit)})
	if err != nil {
		return nil, fmt.Errorf("events.load-slice: %w", err)
	}
	return rawEs, nil
}
