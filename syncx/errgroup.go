package syncx

import (
	"errors"
	"sync"
)

type ErrorGroup struct {
	mx   sync.RWMutex
	errs []error
}

func NewErrorGroup(errs ...error) *ErrorGroup {
	g := &ErrorGroup{}
	g.Append(errs...)
	return g
}

func (g *ErrorGroup) Append(errs ...error) {
	g.mx.Lock()
	defer g.mx.Unlock()
	for _, err := range errs {
		if err == nil {
			continue
		}
		g.errs = append(g.errs, err)
	}
}

func (g *ErrorGroup) Error() error {
	g.mx.RLock()
	defer g.mx.RUnlock()
	return errors.Join(g.errs...)
}
