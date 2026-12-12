package downstream

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// RunTestDelayedWatchDelivery stops the watch after 21 writes. A successful write does
// not mean that the watcher has sent an event yet. Keep the slow reader and all upstream
// checks. Wait for the ten events that the test requires before we stop the producer.
func delayedWatchDelivery(ctx context.Context, t *testing.T, store storage.Interface) {
	storagetesting.RunTestDelayedWatchDelivery(ctx, t, delayedStore{store, t})
}

type delayedStore struct {
	storage.Interface
	t *testing.T
}

func (s delayedStore) Watch(ctx context.Context, key string, opts storage.ListOptions) (watch.Interface, error) {
	w, err := s.Interface.Watch(ctx, key, opts)
	if err != nil {
		return nil, err
	}
	return bufferedWatch{w, ctx, s.t}, nil
}

type bufferedWatch struct {
	watch.Interface
	ctx context.Context
	t   *testing.T
}

func (w bufferedWatch) Stop() {
	defer w.Interface.Stop()
	const minimum = 10 // Kubernetes v0.34.1, pkg/storage/testing/watcher_tests.go
	events := w.ResultChan()
	err := wait.PollUntilContextTimeout(w.ctx, time.Millisecond, 5*time.Second, true,
		func(context.Context) (bool, error) { return len(events) >= minimum, nil })
	if err != nil {
		w.t.Errorf("watch buffered %d of %d required events before Stop: %v", len(events), minimum, err)
	}
}

// Hold the tenth event until Stop has started. Only the upstream reader can drain the queue.
func TestDelayedStopLeavesEventsForTheReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := watch.NewRaceFreeFake()
		for range 9 {
			producer.Add(nil)
		}
		w := bufferedWatch{producer, t.Context(), t}
		done := make(chan struct{})
		go func() {
			w.Stop()
			close(done)
		}()
		synctest.Wait()
		if producer.IsStopped() {
			t.Fatal("Stop closed the watch before the tenth event")
		}
		producer.Add(nil)
		<-done
		if !producer.IsStopped() || len(w.ResultChan()) != 10 {
			t.Fatalf("stopped=%v, unread events=%d", producer.IsStopped(), len(w.ResultChan()))
		}
	})
}
