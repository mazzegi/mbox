package entity_v3

// func (s *Store[T]) AddOrUpdateQueriesDefaultIndex(fields ...blobix_v2.IndexField[T]) error {
// 	blobFields := slicesx.Map(fields, func(f blobix_v2.IndexField[T]) blobix_v2.IndexField[Blob[T]] {
// 		return blobix_v2.IndexField[Blob[T]]{
// 			Descriptor: f.Descriptor,
// 			ValueFunc:  func(b Blob[T]) any { return f.ValueFunc(b.Data) },
// 		}
// 	})
// 	// add deleted
// 	blobFields = append(blobFields, blobix_v2.IF("deleted", blobix_v2.IndexFieldInt, "v1", func(b Blob[T]) any { return b.Deleted }))

// 	return s.snapBucket.AddOrUpdateIndex("default", blobFields...)
// }

// func (s *Store[T]) Query(q query.Query) ([]T, error) {
// 	// append "deleted"
// 	q.Conditions = append(q.Conditions, query.C("deleted", query.ComparatorEqual, 0))

// 	bs, err := s.snapBucket.Query("default", q)
// 	if err != nil {
// 		return nil, fmt.Errorf("snap_bucket.query: %w", err)
// 	}
// 	return slicesx.Map(bs, func(b Blob[T]) T { return b.Data }), nil
// }
