package lifetime

import (
	"context"
	"fmt"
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
}

func (scope *Scope) Context() context.Context {
	return scope.ctx
}

func (scope *Scope) Done() <-chan struct{} {
	return scope.ctx.Done()
}

func (scope *Scope) Go(name string, fnc func(*Scope)) {
	scope.mx.Lock()
	defer scope.mx.Unlock()

	childName := scope.name + "/" + strings.ReplaceAll(name, "/", "_")
	childScope := NewScope(childName, scope.ctx)
	scope.childs = append(scope.childs, childScope)
	childScope.wg.Go(func() {
		log.Debugf("go: %s", childScope.name)
		fnc(childScope)
		log.Debugf("go: %s ... done", childScope.name)
	})
}

func (scope *Scope) Wait(timeout time.Duration) error {
	scope.mx.RLock()
	defer scope.mx.RUnlock()

	errG := syncx.NewErrorGroup()
	wg := sync.WaitGroup{}
	for _, c := range scope.childs {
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
