package udp

import (
	"context"
	"sync"
)

// RunAll runs one RunSender per sender config and one RunListener per listener
// config in parallel. The first error cancels the rest; nil is returned on
// clean shutdown.
func RunAll(ctx context.Context, senders []SenderConfig, listeners []ListenerConfig) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, len(senders)+len(listeners))
	start := func(fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil {
				errCh <- err
			}
			// Any component finishing (normally, e.g. a count-limited sender
			// reaching its limit, or with an error) cancels the rest — a
			// count-limited sender must be able to stop an infinite listener.
			cancel()
		}()
	}

	for _, sc := range senders {
		sc := sc
		start(func() error { return RunSender(ctx, sc) })
	}
	for _, lc := range listeners {
		lc := lc
		start(func() error { return RunListener(ctx, lc) })
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		return err // first error; order undefined but any error is fatal
	}
	return nil
}
