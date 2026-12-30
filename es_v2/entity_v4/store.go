package entity_v4

import (
	"database/sql"
	"fmt"
	"strings"

	esv2 "github.com/mazzegi/mbox/es_v2"
	"github.com/mazzegi/mbox/makex"
	"github.com/mazzegi/mbox/query"
	"github.com/mazzegi/mbox/sqlitex"
	"github.com/mazzegi/mbox/sqlx"
	"github.com/mazzegi/mbox/urn"
	"github.com/wI2L/jsondiff"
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
	EntityID string         `json:"entity_id"`
	Patch    jsondiff.Patch `json:"patch"`
}

type UpdateAction string

const (
	UpdateActionNone   UpdateAction = "none"
	UpdateActionCreate UpdateAction = "create"
	UpdateActionChange UpdateAction = "change"
	UpdateActionDelete UpdateAction = "delete"
)

type UpdateResult struct {
	ID           string
	Action       UpdateAction
	Patch        jsondiff.Patch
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

func NewStore[T Entity](prefix string, db *sqlitex.DB) (*Store[T], error) {
	eventStore, err := esv2.NewSqliteXStore(db)
	if err != nil {
		return nil, fmt.Errorf("esv2.new_sqlitex_store: %w", err)
	}
	snapshotStore, err := newSnapshotStore(db)
	if err != nil {
		return nil, fmt.Errorf("new_snapshot_store: %w", err)
	}

	codec := esv2.NewCodec()
	codec.Register[Created[T]](urn.Make(prefix, "created").String())
	codec.Register[Deleted[T]](urn.Make(prefix, "deleted").String())
	codec.Register[Changed[T]](urn.Make(prefix, "changed").String())

	return &Store[T]{
		prefix:    prefix,
		db:        db,
		events:    eventStore,
		snapshots: snapshotStore,
		codec:     codec,
	}, nil
}

type Store[T Entity] struct {
	prefix    string
	db        *sqlitex.DB
	events    *esv2.SqliteXStore
	snapshots *snapshotStore
	codec     *esv2.Codec
}

func (s *Store[T]) Close() {
	s.events.Close()
	s.snapshots.close()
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
	bl, found, err := s.snapshots.load[Blob[T]](s.prefix, entityID)
	if err != nil {
		return makex.ZeroOf[Blob[T]](), false, fmt.Errorf("snapshots.load: %w", err)
	}
	if !found {
		return makex.ZeroOf[Blob[T]](), false, nil
	}
	return bl, true, nil
}

func (s *Store[T]) Diff(old, new T) (jsondiff.Patch, error) {
	// creates RFC 6902 Patch
	patch, err := jsondiff.Compare(old, new)
	if err != nil {
		return nil, fmt.Errorf("jsondiff.compare: %w", err)
	}
	return patch, nil
}

func (s *Store[T]) Save(ent T, meta esv2.MetaData) (UpdateResult, error) {
	res, err := sqlx.TransactWithResult(s.db, func(tx *sql.Tx) (UpdateResult, error) {
		entityID := ent.EntityID()
		bl, found, err := s.snapshots.loadTx[Blob[T]](tx, s.prefix, entityID)
		if err != nil {
			return UpdateResult{}, fmt.Errorf("snapshots.load: %w", err)
		}
		switch {
		case !bool(found) || bl.StreamVersion == 0:
			return s.createTx(tx, ent, meta)

		default: // handles also the case that entity was deleted - now it is obviously not any more
			return s.updateTx(tx, ent, bl.Data, bl.StreamVersion, meta)
		}
	})
	if err != nil {
		return UpdateResult{}, fmt.Errorf("sqlx.transact: %w", err)
	}
	return res, nil
}

func (s *Store[T]) updateTx(tx *sql.Tx, newEnt T, oldEnt T, ver uint64, meta esv2.MetaData) (UpdateResult, error) {
	entityID := oldEnt.EntityID()
	newEntityID := newEnt.EntityID()
	if entityID != newEntityID {
		return UpdateResult{}, fmt.Errorf("old and new have different ids: old=%q; new=%q", entityID, newEntityID)
	}
	patch, err := s.Diff(oldEnt, newEnt)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("diff: %w", err)
	}
	if len(patch) == 0 {
		return UpdateResult{
			ID:           entityID,
			Action:       UpdateActionNone,
			Version:      ver,
			StoreVersion: s.events.StoreVersionTx(tx),
		}, nil
	}

	e := Changed[T]{
		Base:     esv2.MakeBaseV7WithMeta(meta),
		EntityID: entityID,
		Patch:    patch,
	}
	re, err := s.codec.Encode(e)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("encode changed event: %w", err)
	}
	err = s.events.AppendToStreamTx(tx, s.StreamID(entityID), ver, re)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("append changed event: %w", err)
	}

	bl := Blob[T]{
		EntityID:      entityID,
		StreamID:      string(s.StreamID(entityID)),
		StreamVersion: ver + 1,
		Deleted:       false,
		Data:          newEnt,
	}
	err = s.snapshots.saveTx(tx, s.prefix, entityID, bl)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("snapshots.save: %w", err)
	}

	return UpdateResult{
		ID:           entityID,
		Action:       UpdateActionChange,
		Patch:        patch,
		Version:      bl.StreamVersion,
		StoreVersion: s.events.StoreVersionTx(tx),
	}, nil
}

func (s *Store[T]) Delete(entityID string, meta esv2.MetaData) (UpdateResult, error) {
	res, err := sqlx.TransactWithResult(s.db, func(tx *sql.Tx) (UpdateResult, error) {
		bl, found, err := s.snapshots.loadTx[Blob[T]](tx, s.prefix, entityID)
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
		currVer := bl.StreamVersion
		err = s.events.AppendToStreamTx(tx, s.StreamID(entityID), currVer, re)
		if err != nil {
			return UpdateResult{}, fmt.Errorf("append delete event: %w", err)
		}
		newBl := Blob[T]{
			EntityID:      entityID,
			StreamID:      string(s.StreamID(entityID)),
			StreamVersion: currVer + 1,
			Deleted:       true,
			Data:          bl.Data,
		}
		err = s.snapshots.saveTx(tx, s.prefix, entityID, newBl)
		if err != nil {
			return UpdateResult{}, fmt.Errorf("snapshots.save: %w", err)
		}
		return UpdateResult{
			ID:           entityID,
			Action:       UpdateActionDelete,
			Version:      newBl.StreamVersion,
			StoreVersion: s.events.StoreVersionTx(tx),
		}, nil
	})
	if err != nil {
		return UpdateResult{}, fmt.Errorf("sqlx.transact: %w", err)
	}
	return res, nil
}

func (s *Store[T]) createTx(tx *sql.Tx, ent T, meta esv2.MetaData) (UpdateResult, error) {
	e := Created[T]{
		Base:   esv2.MakeBaseWithMeta(meta),
		Entity: ent,
	}
	re, err := s.codec.Encode(e)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("encode created event: %w", err)
	}
	entityID := ent.EntityID()

	err = s.events.AppendToStreamTx(tx, s.StreamID(entityID), 0, re)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("append created event: %w", err)
	}
	bl := Blob[T]{
		EntityID:      entityID,
		StreamID:      string(s.StreamID(entityID)),
		StreamVersion: 1,
		Deleted:       false,
		Data:          ent,
	}
	err = s.snapshots.saveTx(tx, s.prefix, entityID, bl)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("snapshots.save: %w", err)
	}

	return UpdateResult{
		ID:           entityID,
		Action:       UpdateActionCreate,
		Version:      1,
		StoreVersion: s.events.StoreVersionTx(tx),
	}, nil
}

func (s *Store[T]) EventsSinceVersion(ver uint64, limit int) ([]esv2.RawEvent, error) {
	rawEs, err := s.events.LoadAllStreamsSliceFromVersion(ver, esv2.LimitOffset{Offset: 0, Limit: uint64(limit)})
	if err != nil {
		return nil, fmt.Errorf("events.load-slice: %w", err)
	}
	return rawEs, nil
}
