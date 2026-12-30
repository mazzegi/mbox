package esv2

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/mazzegi/mbox/query"
	"github.com/mazzegi/mbox/sqlitex"
	"github.com/mazzegi/mbox/sqlx"
)

var (
	_ Store = (*SqliteXStore)(nil)
)

const v1_init = `
CREATE TABLE IF NOT EXISTS events (
	id				TEXT,
	store_index		INTEGER,
	stream_id		TEXT,
	stream_index	INTEGER,
	occurred_on		TEXT,
	recorded_on		TEXT,
	type 			TEXT,
	data			TEXT,
	PRIMARY KEY (store_index)	
);

CREATE INDEX IF NOT EXISTS idx_events_stream
ON events (stream_id, stream_index);
`

func NewSqliteXStore(db *sqlitex.DB) (*SqliteXStore, error) {
	s := &SqliteXStore{
		db: db,
	}
	err := s.init()
	if err != nil {
		s.db.Close()
		return nil, fmt.Errorf("init: %w", err)
	}

	err = s.prepare()
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("prepare: %w", err)
	}

	return s, nil
}

func (s *SqliteXStore) init() error {
	_, err := s.db.Exec(v1_init)
	if err != nil {
		return fmt.Errorf("exec v1_init: %w", err)
	}
	return nil
}

func (s *SqliteXStore) Close() {
	s.statements.close()
}

type SqliteXStore struct {
	db         *sqlitex.DB
	statements statements
}

type statements struct {
	insertEvents *sql.Stmt
}

func (stmts statements) close() {
	for _, stmt := range []*sql.Stmt{stmts.insertEvents} {
		if stmt == nil {
			continue
		}
		stmt.Close()
	}
}

func (s *SqliteXStore) prepare() error {
	var err error
	s.statements.insertEvents, err = s.db.PrepareExecContext(context.Background(),
		"INSERT INTO events (id, store_index, stream_id, stream_index, occurred_on, recorded_on, type, data) VALUES(?,?,?,?,?,?,?,?);",
	)
	if err != nil {
		return fmt.Errorf("prepare insert events: %w", err)
	}
	return nil
}

func formatTime(t time.Time) string {
	return t.Format(time.RFC3339Nano)
}

func parseTime(s string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t
}

func (s *SqliteXStore) StreamVersionTx(tx *sql.Tx, streamID StreamID) uint64 {
	row := tx.QueryRow("SELECT MAX(stream_index)+1 FROM events WHERE stream_id = ?;", streamID)
	var ver uint64
	err := row.Scan(&ver)
	if err != nil {
		return 0
	}
	return ver
}

func (s *SqliteXStore) StoreVersionTx(tx *sql.Tx) uint64 {
	row := tx.QueryRow("SELECT MAX(store_index)+1 FROM events;")
	var ver uint64
	err := row.Scan(&ver)
	if err != nil {
		return 0
	}
	return ver
}

func (s *SqliteXStore) StreamVersion(streamID StreamID) uint64 {
	row := s.db.QueryRow("SELECT MAX(stream_index)+1 FROM events WHERE stream_id = ?;", streamID)
	var ver uint64
	err := row.Scan(&ver)
	if err != nil {
		return 0
	}
	return ver
}

func (s *SqliteXStore) StoreVersion() uint64 {
	row := s.db.QueryRow("SELECT MAX(store_index)+1 FROM events;")
	var ver uint64
	err := row.Scan(&ver)
	if err != nil {
		return 0
	}
	return ver
}

func (s *SqliteXStore) AppendToStreamTx(tx *sql.Tx, streamID StreamID, expectedVersion uint64, events ...RawEvent) error {
	streamVer := s.StreamVersionTx(tx, streamID)
	if streamVer != expectedVersion {
		return newExpectedVersionError(expectedVersion, streamVer)
	}
	storeVer := s.StoreVersionTx(tx)
	for _, e := range events {
		_, err := tx.Stmt(s.statements.insertEvents).Exec(
			e.ID,
			storeVer,
			streamID,
			streamVer,
			formatTime(e.OccurredOn),
			formatTime(time.Now().UTC()),
			e.Type,
			string(e.Data),
		)
		if err != nil {
			return err
		}
		storeVer++
		streamVer++
	}
	return nil
}

func (s *SqliteXStore) AppendToStream(streamID StreamID, expectedVersion uint64, events ...RawEvent) error {
	return sqlx.Transact(s.db, func(tx *sql.Tx) error {
		return s.AppendToStreamTx(tx, streamID, expectedVersion, events...)
	})
}

func (s *SqliteXStore) Find(id string) (RawEvent, query.Found, error) {
	row := s.db.QueryRow(`
		SELECT 
			id, store_index, stream_id, stream_index, occurred_on, recorded_on, type, data 
		FROM events
		WHERE id = ?;
	`, string(id))
	re, err := scanEvent(row)
	switch {
	case err == nil:
		return re, true, nil

	case errors.Is(err, sql.ErrNoRows):
		return RawEvent{}, false, nil

	default:
		return RawEvent{}, false, fmt.Errorf("scan_event: %w", err)
	}
}

func (s *SqliteXStore) LoadSlice(streamID StreamID, lo LimitOffset) (RawEvents, error) {
	var rows *sql.Rows
	var err error
	if streamID.IsAll() {
		rows, err = s.db.Query(`SELECT id, store_index, stream_id, stream_index, occurred_on, recorded_on, type, data
			FROM events ORDER BY store_index ASC LIMIT ?,?;`, lo.Offset, lo.Limit)
	} else {
		rows, err = s.db.Query(`SELECT id, store_index, stream_id, stream_index, occurred_on, recorded_on, type, data
			FROM events WHERE stream_id = ? ORDER BY stream_index ASC LIMIT ?,?;`, streamID, lo.Offset, lo.Limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := RawEvents{}
	for rows.Next() {
		evt, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		res = append(res, evt)
	}
	return res, nil
}

func (s *SqliteXStore) LoadAllStreamsSliceFromVersion(version uint64, lo LimitOffset) (RawEvents, error) {
	rows, err := s.db.Query(`SELECT id, store_index, stream_id, stream_index, occurred_on, recorded_on, type, data
			FROM events WHERE store_index >= ? ORDER BY store_index ASC LIMIT ?,?;`, version, lo.Offset, lo.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := RawEvents{}
	for rows.Next() {
		evt, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		res = append(res, evt)
	}
	return res, nil
}

func (s *SqliteXStore) LoadStreamSliceFromVersion(streamID StreamID, version uint64, lo LimitOffset) (RawEvents, error) {
	rows, err := s.db.Query(`SELECT id, store_index, stream_id, stream_index, occurred_on, recorded_on, type, data
			FROM events WHERE stream_index >= ? AND stream_id = ? ORDER BY stream_index ASC LIMIT ?,?;`, version, streamID, lo.Offset, lo.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := RawEvents{}
	for rows.Next() {
		evt, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		res = append(res, evt)
	}
	return res, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanEvent(scanner rowScanner) (RawEvent, error) {
	var (
		id          sql.NullString
		storeIndex  sql.NullInt64
		streamID    sql.NullString
		streamIndex sql.NullInt64
		occurredOn  sql.NullString
		recordedOn  sql.NullString
		typ         sql.NullString
		data        sql.NullString
	)
	err := scanner.Scan(&id, &storeIndex, &streamID, &streamIndex, &occurredOn, &recordedOn, &typ, &data)
	if err != nil {
		return RawEvent{}, fmt.Errorf("scanner.scan: %w", err)
	}
	return RawEvent{
		ID:          id.String,
		StoreIndex:  uint64(storeIndex.Int64),
		StreamID:    streamID.String,
		StreamIndex: uint64(streamIndex.Int64),
		OccurredOn:  parseTime(occurredOn.String),
		RecordedOn:  parseTime(recordedOn.String),
		Type:        typ.String,
		Data:        json.RawMessage(data.String),
	}, nil
}
