package syncx

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// WaitTimeout waits for the passt WaitGroup to be done until the passt timeout expires.
// timeout == 0 means no timeout at all.
func WaitTimeout(wg *sync.WaitGroup, timeout time.Duration) error {
	if timeout == 0 {
		// timeout == 0 means NO timeout
		wg.Wait()
		return nil
	}

	waitC := make(chan struct{})
	go func() {
		defer close(waitC)
		wg.Wait()
	}()
	select {
	case <-waitC:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("timeout")
	}
}

func IsContextDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func WaitCtx(ctx context.Context, timeout time.Duration) {
	if IsContextDone(ctx) {
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(timeout):
	}
}
