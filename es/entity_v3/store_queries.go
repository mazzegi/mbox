package entity_v3

import (
	"fmt"

	"github.com/mazzegi/mbox/blobix_v2"
	"github.com/mazzegi/mbox/query"
	"github.com/mazzegi/mbox/slicesx"
)

func (s *Store[T]) AddOrUpdateQueriesDefaultIndex(fields ...blobix_v2.IndexField[T]) error {
	blobFields := slicesx.Map(fields, func(f blobix_v2.IndexField[T]) blobix_v2.IndexField[Blob[T]] {
		return blobix_v2.IndexField[Blob[T]]{
			Descriptor: f.Descriptor,
			ValueFunc:  func(b Blob[T]) any { return f.ValueFunc(b.Data) },
		}
	})
	return s.snapBucket.AddOrUpdateIndex("default", blobFields...)
}

func (s *Store[T]) Query(q query.Query) ([]T, error) {
	bs, err := s.snapBucket.Query("default", q)
	if err != nil {
		return nil, fmt.Errorf("snap_bucket.query: %w", err)
	}
	return slicesx.Map(bs, func(b Blob[T]) T { return b.Data }), nil
}
