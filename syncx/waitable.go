package syncx

import (
	"sync"
	"time"
)

type ErrorWaitable interface {
	WaitError() error
}

func NewWaitGroupErrorWaitable() *WaitGroupErrorWaitable {
	return &WaitGroupErrorWaitable{
		wg:  &sync.WaitGroup{},
		err: NewValue[error](),
	}
}

type WaitGroupErrorWaitable struct {
	wg  *sync.WaitGroup
	err *Value[error]
}

func (w *WaitGroupErrorWaitable) Add(delta int) {
	w.wg.Add(delta)
}

func (w *WaitGroupErrorWaitable) Done() {
	w.wg.Done()
}

func (w *WaitGroupErrorWaitable) DoneWithError(err error) {
	w.err.Set(err)
	w.wg.Done()
}

func (w *WaitGroupErrorWaitable) Wait() {
	w.wg.Wait()
}

func (w *WaitGroupErrorWaitable) WaitError() error {
	w.wg.Wait()
	return w.err.Get()
}

func (w *WaitGroupErrorWaitable) WaitTimeout(timeout time.Duration) {
	WaitTimeout(w.wg, timeout)
}

func (w *WaitGroupErrorWaitable) WaitTimeoutError(timeout time.Duration) error {
	WaitTimeout(w.wg, timeout)
	return w.err.Get()
}

func (w *WaitGroupErrorWaitable) Error() error {
	return w.err.Get()
}
