package sqlx

import (
	"database/sql"
	"fmt"

	"github.com/mazzegi/mbox/makex"
)

type TransactionStarter interface {
	Begin() (*sql.Tx, error)
}

// Transact encapsulates the call to fn into a transaction
func Transact(db TransactionStarter, fn func(tx *sql.Tx) error) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("begin-tx: %w", err)
	}
	err = fn(tx)
	if err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// Transact encapsulates the call to fn with return type RESULT into a transaction
func TransactWithResult[RESULT any](db TransactionStarter, fn func(tx *sql.Tx) (RESULT, error)) (RESULT, error) {
	tx, err := db.Begin()
	if err != nil {
		return makex.ZeroOf[RESULT](), fmt.Errorf("begin-tx: %w", err)
	}
	res, err := fn(tx)
	if err != nil {
		tx.Rollback()
		return makex.ZeroOf[RESULT](), fmt.Errorf("fnc: %w", err)
	}
	err = tx.Commit()
	if err != nil {
		return makex.ZeroOf[RESULT](), fmt.Errorf("commit: %w", err)
	}
	return res, nil
}
