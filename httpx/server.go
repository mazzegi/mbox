package httpx

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/mazzegi/mbox/syncx"
)

func StartServerCtx(ctx context.Context, bind string, handler http.Handler) *syncx.WaitGroupErrorWaitable {
	waitable := syncx.NewWaitGroupErrorWaitable()
	waitable.Add(1)
	go func() {
		var werr error
		defer func() {
			waitable.DoneWithError(werr)
		}()

		httpServer := &http.Server{
			Addr:    bind,
			Handler: handler,
		}

		serverDoneC := make(chan error)
		go func() {
			serverDoneC <- httpServer.ListenAndServe()
		}()

		shutdown := func() error {
			sdctx, sdcancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer sdcancel()
			err := httpServer.Shutdown(sdctx)
			if err != nil {
				return fmt.Errorf("http.server.shutdown: %w", err)
			}
			err = <-serverDoneC
			switch {
			case errors.Is(err, http.ErrServerClosed):
				return nil
			default:
				return fmt.Errorf("listen_and_serve: %w", err)
			}
		}

		select {
		case err := <-serverDoneC:
			// server is done without calling shutdown or close - set err
			werr = err
			return

		case <-ctx.Done():
			werr = shutdown()
			return
		}
	}()
	return waitable
}
