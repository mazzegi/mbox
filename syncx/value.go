package syncx

import "sync"

func NewValue[T any]() *Value[T] {
	return &Value[T]{}
}

type Value[T any] struct {
	mx   sync.RWMutex
	data T
}

func (v *Value[T]) Set(t T) *Value[T] {
	v.mx.Lock()
	defer v.mx.Unlock()
	v.data = t
	return v
}

func (v *Value[T]) Get() T {
	v.mx.RLock()
	defer v.mx.RUnlock()
	return v.data
}
