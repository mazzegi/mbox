package lifetime

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mazzegi/log"
	"github.com/mazzegi/mbox/syncx"
)

// CONSTRUCTORS

func NewScope(name string, ctx context.Context) *Scope {
	return &Scope{
		name: name,
		ctx:  ctx,
		wg:   &sync.WaitGroup{},
	}
}

// SCOPE
type Scope struct {
	name   string
	mx     sync.RWMutex
	ctx    context.Context
	wg     *sync.WaitGroup
	childs []*Scope
	// closed is set (under mx) as soon as Wait is called. From then on, Go no
	// longer starts goroutines, so Wait can never miss a child and a goroutine
	// calling Go during shutdown can never deadlock against Wait.
	closed bool
}

func (scope *Scope) Context() context.Context {
	return scope.ctx
}

func (scope *Scope) Done() <-chan struct{} {
	return scope.ctx.Done()
}

func (scope *Scope) Go(name string, fnc func(*Scope)) (child *Scope) {
	scope.mx.Lock()
	defer scope.mx.Unlock()

	childName := scope.name + "/" + strings.ReplaceAll(name, "/", "_")
	childScope := NewScope(childName, scope.ctx)
	if scope.closed {
		// scope is already shutting down: do not start anything.
		// The returned scope has no goroutine, so Wait on it returns immediately.
		log.Warnf("go: %s ... rejected, scope [%s] is waiting for its children", childScope.name, scope.name)
		return childScope
	}
	scope.childs = append(scope.childs, childScope)
	childScope.wg.Go(func() {
		log.Debugf("go: %s", childScope.name)
		fnc(childScope)
		log.Debugf("go: %s ... done", childScope.name)
	})
	return childScope
}

func (scope *Scope) Wait(timeout time.Duration) error {
	// Mark the scope as closed and snapshot the children, but do NOT hold the
	// lock while waiting: goroutines of this scope may be calling Go right now.
	scope.mx.Lock()
	scope.closed = true
	childs := slices.Clone(scope.childs)
	scope.mx.Unlock()

	errG := syncx.NewErrorGroup()
	wg := sync.WaitGroup{}
	for _, c := range childs {
		wg.Go(func() {
			log.Debugf("wait: %s", c.name)
			err := c.Wait(timeout)
			if err != nil {
				errG.Append(fmt.Errorf("wait for [%s]: %w", c.name, err))
			}
			log.Debugf("wait: %s ... done", c.name)
		})
	}
	err := syncx.WaitTimeout(scope.wg, timeout)
	if err != nil {
		errG.Append(fmt.Errorf("wait for [%s]: %w", scope.name, err))
	}
	wg.Wait()
	return errG.Error()
}
