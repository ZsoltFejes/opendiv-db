package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// errSignal is the cause with which the context of untilSignal ends.
var errSignal = errors.New("received a signal")

// untilSignal returns a context that ends with the first SIGTERM or SIGINT. The second one ends the program at once with exit
// code 1, whatever it is doing: nothing waits for it, not even the log. release must be called when the context is not needed
// any more.
//
// The program also goes on when nobody reads its log any more. Otherwise, writing the next line would kill it, for example in the
// middle of stopping after Ctrl+C, which ends the reader of the log too.
func untilSignal() (ctx context.Context, release func()) {
	signal.Ignore(syscall.SIGPIPE)
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, os.Interrupt)
	ctx, cancel := context.WithCancelCause(context.Background())
	released := make(chan struct{})
	var waiting sync.WaitGroup
	waiting.Go(func() {
		select {
		case received := <-signals:
			cancel(fmt.Errorf("%w: %v", errSignal, received))
		case <-released:
			return
		}
		select {
		case <-signals:
			os.Exit(1)
		case <-released:
		}
	})
	return ctx, func() {
		signal.Stop(signals)
		close(released)
		waiting.Wait()
		cancel(nil)
	}
}
