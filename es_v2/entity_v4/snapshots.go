package entity_v4

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mazzegi/mbox/makex"
	"github.com/mazzegi/mbox/query"
	"github.com/mazzegi/mbox/sqlitex"
)

const snapshot_store_v1_init = `
CREATE TABLE IF NOT EXISTS snapshots (
	scope 		TEXT,
	key	   		TEXT,		
	data  		TEXT,
	PRIMARY KEY (scope, key)
);
`

func newSnapshotStore(db *sqlitex.DB) (*snapshotStore, error) {
	s := &snapshotStore{
		db: db,
	}
	_, err := s.db.Exec(snapshot_store_v1_init)
	if err != nil {
		return nil, fmt.Errorf("exec-init: %w", err)
	}
	s.stmtInsert, err = s.db.PrepareExec("INSERT OR REPLACE INTO snapshots (scope, key, data) VALUES(?,?,?);")
	if err != nil {
		return nil, fmt.Errorf("prepare-exec: %w", err)
	}
	// use prepare_exec to ensure that reads and writes within one transaction are using the same underlying database
	s.stmtLoad, err = s.db.PrepareExec("SELECT data FROM snapshots WHERE scope = ? and key = ?;")
	if err != nil {
		return nil, fmt.Errorf("prepare-exec: %w", err)
	}
	return s, nil
}

type snapshotStore struct {
	db         *sqlitex.DB
	stmtInsert *sql.Stmt
	stmtLoad   *sql.Stmt
}

func (s *snapshotStore) close() {
	if s.stmtInsert != nil {
		s.stmtInsert.Close()
	}
	if s.stmtLoad != nil {
		s.stmtLoad.Close()
	}
}

func (s *snapshotStore) saveTx(tx *sql.Tx, scope, key string, value any) error {
	bs, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("json.marshal: %w", err)
	}
	_, err = tx.Stmt(s.stmtInsert).Exec(scope, key, string(bs))
	if err != nil {
		return fmt.Errorf("exec_insert: %w", err)
	}
	return nil
}

func (s *snapshotStore) loadTx[T any](tx *sql.Tx, scope, key string) (T, query.Found, error) {
	row := tx.Stmt(s.stmtLoad).QueryRow(scope, key)
	var data string
	err := row.Scan(&data)
	if err != nil {
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return makex.ZeroOf[T](), false, nil

		default:
			return makex.ZeroOf[T](), false, fmt.Errorf("scan: %w", err)
		}
	}
	var t T
	err = json.Unmarshal([]byte(data), &t)
	if err != nil {
		return makex.ZeroOf[T](), false, fmt.Errorf("json.unmarshal: %w", err)
	}
	return t, true, nil
}

func (s *snapshotStore) load[T any](scope, key string) (T, query.Found, error) {
	row := s.stmtLoad.QueryRow(scope, key)
	var data string
	err := row.Scan(&data)
	if err != nil {
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return makex.ZeroOf[T](), false, nil

		default:
			return makex.ZeroOf[T](), false, fmt.Errorf("scan: %w", err)
		}
	}
	var t T
	err = json.Unmarshal([]byte(data), &t)
	if err != nil {
		return makex.ZeroOf[T](), false, fmt.Errorf("json.unmarshal: %w", err)
	}
	return t, true, nil
}
