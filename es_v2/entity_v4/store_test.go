package entity_v4

import (
	"path/filepath"
	"testing"
	"uuid"

	esv2 "github.com/mazzegi/mbox/es_v2"
	"github.com/mazzegi/mbox/sqlitex"
	"github.com/mazzegi/mbox/testx"
)

type testEntity struct {
	ID    string `json:"id"`
	Value int    `json:"value"`
}

func (e testEntity) EntityID() string { return e.ID }

func TestStore(t *testing.T) {
	tx := testx.NewTx(t)

	dbFile := filepath.Join(t.TempDir(), "entity_v4_test.db")
	db, err := sqlitex.NewDB(dbFile)
	tx.AssertNoErr(err)
	t.Cleanup(db.Close)

	store, err := NewStore[testEntity]("test_entity", db)
	tx.AssertNoErr(err)
	t.Cleanup(store.Close)

	v1 := testEntity{ID: uuid.NewV7().String(), Value: 1}
	res, err := store.Save(v1, esv2.UserMeta("test"))
	tx.AssertNoErr(err)
	tx.AssertEqual(UpdateResult{
		ID:           v1.ID,
		Action:       UpdateActionCreate,
		Version:      1,
		StoreVersion: 1,
	}, res)

	// change
	v1.Value = 2
	res, err = store.Save(v1, esv2.UserMeta("test"))
	tx.AssertNoErr(err)
	tx.AssertEqual(UpdateResult{
		ID:           v1.ID,
		Action:       UpdateActionChange,
		Patch:        res.Patch, // we dont care at the moment
		Version:      2,
		StoreVersion: 2,
	}, res)

	// find
	bl, found, err := store.LoadBlob(v1.ID)
	tx.AssertNoErr(err)
	tx.Assert(bool(found))
	tx.AssertEqual(Blob[testEntity]{
		EntityID:      v1.ID,
		StreamID:      string(store.StreamID(v1.ID)),
		StreamVersion: 2,
		Deleted:       false,
		Data:          v1,
	}, bl)

	//delete
	res, err = store.Delete(v1.ID, esv2.UserMeta("test"))
	tx.AssertNoErr(err)
	tx.AssertEqual(UpdateResult{
		ID:           v1.ID,
		Action:       UpdateActionDelete,
		Version:      3,
		StoreVersion: 3,
	}, res)
	// find after delete
	bl, found, err = store.LoadBlob(v1.ID)
	tx.AssertNoErr(err)
	tx.Assert(bool(found))
	tx.AssertEqual(Blob[testEntity]{
		EntityID:      v1.ID,
		StreamID:      string(store.StreamID(v1.ID)),
		StreamVersion: 3,
		Deleted:       true,
		Data:          v1,
	}, bl)

	// reincarnate
	v1.Value = 3
	res, err = store.Save(v1, esv2.UserMeta("test"))
	tx.AssertNoErr(err)
	tx.AssertEqual(UpdateResult{
		ID:           v1.ID,
		Action:       UpdateActionChange,
		Patch:        res.Patch, // we dont care at the moment
		Version:      4,
		StoreVersion: 4,
	}, res)

	// find
	bl, found, err = store.LoadBlob(v1.ID)
	tx.AssertNoErr(err)
	tx.Assert(bool(found))
	tx.AssertEqual(Blob[testEntity]{
		EntityID:      v1.ID,
		StreamID:      string(store.StreamID(v1.ID)),
		StreamVersion: 4,
		Deleted:       false,
		Data:          v1,
	}, bl)
}
