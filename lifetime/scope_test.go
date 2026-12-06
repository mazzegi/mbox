package lifetime

import (
	"context"
	"testing"
	"time"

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
		scope.Go(subName, func(sub *Scope) {
			for range time.NewTicker(interval).C {

			}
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

	scope.Go("tick_300ms_with_blocking_sub", func(scope *Scope) {
		fncWithBlocking(scope, "tick_300ms_blocking_sub", 300*time.Millisecond)
	})

	<-time.After(300 * time.Millisecond)
	cancel()
	err := scope.Wait(1 * time.Second)
	tx.AssertNoErr(err)
	// tx.AssertErr(err)
	// tx.Assert(strings.Contains(err.Error(), "tick_300ms_blocking_sub"))
}

// 15.12 letzte Bestellung Ferien bis 08.01 inklusive
