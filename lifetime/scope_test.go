package lifetime

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mazzegi/log"
	"github.com/mazzegi/mbox/testx"
)

func TestScopeHappyPath(t *testing.T) {
	tx := testx.NewTx(t)

	fncTick := func(scope *Scope, interval time.Duration) {
		ticker := time.NewTicker(interval)
		for {
			select {
			case <-scope.Done():
				return
			case <-ticker.C:
			}
		}
	}
	fncWithSub := func(scope *Scope, subName string, interval time.Duration) {
		scope.Go(subName, func(sub *Scope) {
			fncTick(sub, interval*2)
		})
		fncTick(scope, interval)
	}

	ctx, cancel := context.WithCancel(context.Background())
	scope := NewScope("main", ctx)

	scope.Go("tick_100ms", func(scope *Scope) {
		fncTick(scope, 100*time.Millisecond)
	})
	scope.Go("tick_200ms", func(scope *Scope) {
		fncTick(scope, 200*time.Millisecond)
	})
	scope.Go("tick_300ms", func(scope *Scope) {
		fncTick(scope, 300*time.Millisecond)
	})

	scope.Go("tick_100ms", func(scope *Scope) {
		fncWithSub(scope, "tick_100ms_sub", 100*time.Millisecond)
	})
	scope.Go("tick_200ms", func(scope *Scope) {
		fncWithSub(scope, "tick_200ms_sub", 200*time.Millisecond)
	})
	scope.Go("tick_300ms", func(scope *Scope) {
		fncWithSub(scope, "tick_300ms_sub", 300*time.Millisecond)
	})

	<-time.After(300 * time.Millisecond)
	cancel()
	err := scope.Wait(1 * time.Second)
	tx.AssertNoErr(err)
}

func TestScopeOneBlocking(t *testing.T) {
	tx := testx.NewTx(t)

	fncTick := func(scope *Scope, interval time.Duration) {
		ticker := time.NewTicker(interval)
		for {
			select {
			case <-scope.Done():
				return
			case <-ticker.C:
			}
		}
	}
	fncWithSub := func(scope *Scope, subName string, interval time.Duration) {
		scope.Go(subName, func(sub *Scope) {
			fncTick(sub, interval*2)
		})
		fncTick(scope, interval)
	}
	fncWithBlocking := func(scope *Scope, subName string, interval time.Duration) {
		child := scope.Go(subName, func(sub *Scope) {
			for range time.NewTicker(interval).C {

			}
		})
		fncTick(scope, interval)
		log.Debugf("fnc_with_blocking: done ...wait for child to be done")
		child.Wait(200 * time.Millisecond)
		log.Debugf("fnc_with_blocking: done ...child done")
	}

	ctx, cancel := context.WithCancel(context.Background())
	scope := NewScope("main", ctx)

	scope.Go("tick_100ms", func(scope *Scope) {
		fncTick(scope, 100*time.Millisecond)
	})
	scope.Go("tick_200ms", func(scope *Scope) {
		fncTick(scope, 200*time.Millisecond)
	})
	scope.Go("tick_300ms", func(scope *Scope) {
		fncTick(scope, 300*time.Millisecond)
	})

	scope.Go("tick_100ms", func(scope *Scope) {
		fncWithSub(scope, "tick_100ms_sub", 100*time.Millisecond)
	})
	scope.Go("tick_200ms", func(scope *Scope) {
		fncWithSub(scope, "tick_200ms_sub", 200*time.Millisecond)
	})
	scope.Go("tick_300ms", func(scope *Scope) {
		fncWithSub(scope, "tick_300ms_sub", 300*time.Millisecond)
	})

	scope.Go("tick_300ms_with_blocking_sub", func(scope *Scope) {
		fncWithBlocking(scope, "tick_300ms_blocking_sub", 300*time.Millisecond)
	})

	<-time.After(300 * time.Millisecond)
	cancel()
	err := scope.Wait(1 * time.Second)
	//tx.AssertNoErr(err)
	tx.AssertErr(err)
	tx.Assert(strings.Contains(err.Error(), "tick_300ms_blocking_sub"))
}

// A goroutine calling Go while its scope is being waited for must neither
// deadlock Wait nor start a new goroutine.
func TestScopeGoDuringWait(t *testing.T) {
	tx := testx.NewTx(t)

	ctx, cancel := context.WithCancel(context.Background())
	scope := NewScope("main", ctx)

	started := make(chan struct{})
	var lateStarted atomic.Bool
	scope.Go("worker", func(w *Scope) {
		close(started)
		<-w.Done()
		// shutdown is in progress: the parent is already waiting
		time.Sleep(50 * time.Millisecond)
		w.Go("late", func(*Scope) { lateStarted.Store(true) })
	})
	<-started
	cancel()

	start := time.Now()
	err := scope.Wait(1 * time.Second)
	tx.AssertNoErr(err)
	tx.Assert(time.Since(start) < 500*time.Millisecond)
	tx.Assert(!lateStarted.Load())
}

// Wait(timeout) must return after ~timeout, independent of the size of the
// scope tree: all scopes wait in parallel, so more scopes must not shorten (or
// prolong) the time anybody gets to shut down.
func TestScopeWaitTimeoutIndependentOfTreeSize(t *testing.T) {
	const (
		timeout   = 300 * time.Millisecond
		tolerance = 250 * time.Millisecond
	)

	// measure builds a tree (breadth^1 + ... + breadth^depth scopes) in which
	// exactly one leaf ignores cancellation until released.
	measure := func(t *testing.T, breadth, depth int) (elapsed time.Duration, err error, total int) {
		for i, n := 1, breadth; i <= depth; i, n = i+1, n*breadth {
			total += n
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		root := NewScope("main", ctx)

		release := make(chan struct{})
		t.Cleanup(func() { close(release) })

		var ready sync.WaitGroup
		ready.Add(total)
		var once sync.Once

		var spawn func(parent *Scope, level int)
		spawn = func(parent *Scope, level int) {
			for i := 0; i < breadth; i++ {
				parent.Go(fmt.Sprintf("n%d", i), func(s *Scope) {
					if level < depth {
						spawn(s, level+1)
					}
					ready.Done()
					hang := false
					if level == depth {
						once.Do(func() { hang = true })
					}
					if hang {
						<-release // ignores s.Done()
						return
					}
					<-s.Done()
				})
			}
		}
		spawn(root, 1)
		ready.Wait()

		cancel()
		start := time.Now()
		err = root.Wait(timeout)
		return time.Since(start), err, total
	}

	var durations []time.Duration
	for _, tc := range []struct{ breadth, depth int }{{1, 2}, {3, 3}, {5, 3}} {
		t.Run(fmt.Sprintf("breadth=%d/depth=%d", tc.breadth, tc.depth), func(t *testing.T) {
			tx := testx.NewTx(t)
			elapsed, err, total := measure(t, tc.breadth, tc.depth)
			t.Logf("scopes=%d wait=%s", total, elapsed)
			tx.AssertErr(err)
			tx.Assert(elapsed >= timeout)
			tx.Assert(elapsed <= timeout+tolerance)
			durations = append(durations, elapsed)
		})
	}
	if len(durations) == 3 {
		t.Logf("durations: %v", durations)
	}
}
