package processor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParallelHandlerInvalidArgs(t *testing.T) {
	t.Parallel()

	var nilHandler HandlerFunc
	require.PanicsWithValue(t, "processor: ParallelHandler: nil handler", func() {
		ParallelHandler(2, nilHandler)
	})

	handler := func(context.Context) (bool, error) { return true, nil }
	require.PanicsWithValue(t, "processor: ParallelHandler: concurrency must be >= 1", func() {
		ParallelHandler(0, handler)
	})
	require.PanicsWithValue(t, "processor: ParallelHandler: concurrency must be >= 1", func() {
		ParallelHandler(-1, handler)
	})
}

func TestParallelHandlerConcurrencyOneCallsDirectly(t *testing.T) {
	t.Parallel()

	expectedErr := errors.New("boom")
	wrapped := ParallelHandler(1, func(context.Context) (bool, error) {
		return false, expectedErr
	})

	wait, err := wrapped(context.Background())
	require.False(t, wait)
	require.ErrorIs(t, err, expectedErr)

	require.PanicsWithValue(t, "single panic", func() {
		panicking := ParallelHandler(1, func(context.Context) (bool, error) {
			panic("single panic")
		})
		_, _ = panicking(context.Background())
	})
}

func TestParallelHandlerRunsAllConcurrently(t *testing.T) {
	t.Parallel()

	const concurrency = 4
	started := make(chan struct{}, concurrency)
	release := make(chan struct{})
	var (
		active    atomic.Int32
		maxActive atomic.Int32
	)

	wrapped := ParallelHandler(concurrency, func(ctx context.Context) (bool, error) {
		cur := active.Add(1)
		defer active.Add(-1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}

		started <- struct{}{}
		select {
		case <-release:
			return true, nil
		case <-ctx.Done():
			return true, ctx.Err()
		}
	})

	var (
		wait bool
		err  error
	)
	done := make(chan struct{})
	go func() {
		wait, err = wrapped(t.Context())
		close(done)
	}()

	for range concurrency {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handlers did not start concurrently")
		}
	}
	close(release)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("parallel handler did not finish")
	}
	require.NoError(t, err)
	require.True(t, wait)
	require.Equal(t, int32(concurrency), maxActive.Load())
}

func TestParallelHandlerAggregatesWait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		results []bool
		want    bool
	}{
		{name: "all wait", results: []bool{true, true, true}, want: true},
		{name: "one continues", results: []bool{true, false, true}, want: false},
		{name: "all continue", results: []bool{false, false}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var idx atomic.Int32
			wrapped := ParallelHandler(len(tt.results), func(context.Context) (bool, error) {
				i := int(idx.Add(1)) - 1
				return tt.results[i], nil
			})

			wait, err := wrapped(t.Context())
			require.NoError(t, err)
			require.Equal(t, tt.want, wait)
		})
	}
}

func TestParallelHandlerJoinsErrors(t *testing.T) {
	t.Parallel()

	errOne := errors.New("one")
	errTwo := errors.New("two")
	var idx atomic.Int32
	wrapped := ParallelHandler(3, func(context.Context) (bool, error) {
		switch idx.Add(1) {
		case 1:
			return false, nil
		case 2:
			return false, errOne
		default:
			return true, errTwo
		}
	})

	wait, err := wrapped(t.Context())
	require.True(t, wait)
	require.ErrorIs(t, err, errOne)
	require.ErrorIs(t, err, errTwo)
	require.Contains(t, err.Error(), "one")
	require.Contains(t, err.Error(), "two")
}

func TestParallelHandlerRecoversHandlerPanic(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	wrapped := ParallelHandler(3, func(context.Context) (bool, error) {
		if calls.Add(1) == 1 {
			panic("handler boom")
		}
		return true, nil
	})

	wait, err := wrapped(context.Background())
	require.True(t, wait)
	require.True(t, IsPermanent(err))

	var panicErr *PanicError
	require.ErrorAs(t, err, &panicErr)
	require.Equal(t, "handler boom", panicErr.Value)
	require.NotEmpty(t, panicErr.Stack)
}

func TestParallelHandlerContextPropagationAndCancel(t *testing.T) {
	t.Parallel()

	type ctxKey string
	const concurrency = 3
	seen := make(chan any, concurrency)
	ctx := context.WithValue(context.Background(), ctxKey("key"), "value")
	wrapped := ParallelHandler(concurrency, func(ctx context.Context) (bool, error) {
		seen <- ctx.Value(ctxKey("key"))
		return true, nil
	})

	wait, err := wrapped(ctx)
	require.NoError(t, err)
	require.True(t, wait)
	for range concurrency {
		require.Equal(t, "value", <-seen)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	wait, err = ParallelHandler(2, func(ctx context.Context) (bool, error) {
		return true, ctx.Err()
	})(canceled)
	require.True(t, wait)
	require.ErrorIs(t, err, context.Canceled)
}

func TestParallelHandlerWithProcessor(t *testing.T) {
	t.Parallel()

	const concurrency = 3
	var (
		active    atomic.Int32
		maxActive atomic.Int32
		started   = make(chan struct{})
		once      sync.Once
	)
	handler := ParallelHandler(concurrency, func(ctx context.Context) (bool, error) {
		cur := active.Add(1)
		defer active.Add(-1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		if active.Load() == int32(concurrency) {
			once.Do(func() { close(started) })
		}
		select {
		case <-time.After(20 * time.Millisecond):
			return true, nil
		case <-ctx.Done():
			return true, ctx.Err()
		}
	})

	rec := newEventRecorder()
	cfg := testConfig("parallel")
	cfg.Interval = time.Hour
	cfg.Timeout = time.Second
	p, err := NewPeriodTask(cfg, handler, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("parallel wave did not reach full concurrency")
	}
	require.Eventually(t, func() bool {
		results, _, _, _, _, _, _ := rec.snapshot()
		return len(results) == 1
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	results, _, _, _, _, _, _ := rec.snapshot()
	require.Equal(t, int32(concurrency), maxActive.Load())
	require.Len(t, results, 1)
	require.True(t, results[0].Wait)
	require.Equal(t, 1, results[0].Attempts)
	require.NoError(t, results[0].Err)
}
