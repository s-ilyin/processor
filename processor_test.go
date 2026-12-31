package processor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type eventRecorder struct {
	mu          sync.Mutex
	started     []ProcessorInfo
	stopped     []ProcessorInfo
	tasks       []TaskInfo
	results     []TaskResult
	attempts    []AttemptInfo
	attemptErrs []error
	skipped     []SkipInfo
	startOrder  []string
}

func newEventRecorder() *eventRecorder {
	return &eventRecorder{}
}

func (r *eventRecorder) StartProcessor(_ context.Context, info ProcessorInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.started = append(r.started, info)
	r.startOrder = append(r.startOrder, "processor_start")
}

func (r *eventRecorder) StopProcessor(_ context.Context, info ProcessorInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = append(r.stopped, info)
	r.startOrder = append(r.startOrder, "processor_stop")
}

func (r *eventRecorder) StartTask(ctx context.Context, info TaskInfo) (context.Context, func(TaskResult)) {
	r.mu.Lock()
	r.tasks = append(r.tasks, info)
	r.mu.Unlock()
	var once sync.Once
	return ctx, func(res TaskResult) {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.results = append(r.results, res)
			r.startOrder = append(r.startOrder, "task_finish")
		})
	}
}

func (r *eventRecorder) StartAttempt(ctx context.Context, info AttemptInfo) (context.Context, func(error)) {
	r.mu.Lock()
	r.attempts = append(r.attempts, info)
	r.mu.Unlock()
	var once sync.Once
	return ctx, func(err error) {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.attemptErrs = append(r.attemptErrs, err)
		})
	}
}

func (r *eventRecorder) TaskSkipped(_ context.Context, info SkipInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.skipped = append(r.skipped, info)
}

func (r *eventRecorder) snapshot() (results []TaskResult, attempts []AttemptInfo, attemptErrs []error, skipped []SkipInfo, order []string, started, stopped int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]TaskResult(nil), r.results...),
		append([]AttemptInfo(nil), r.attempts...),
		append([]error(nil), r.attemptErrs...),
		append([]SkipInfo(nil), r.skipped...),
		append([]string(nil), r.startOrder...),
		len(r.started),
		len(r.stopped)
}

func testStartStopLifecycle(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("lifecycle")
	cfg.Interval = time.Hour
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		return true, nil
	}, WithObserver(rec))
	require.NoError(t, err)

	require.NoError(t, p.Start(t.Context()))
	require.Eventually(t, func() bool {
		results, _, _, _, _, started, _ := rec.snapshot()
		return started == 1 && len(results) >= 1
	}, time.Second, 5*time.Millisecond)

	require.ErrorIs(t, p.Start(t.Context()), ErrAlreadyStarted)
	require.NoError(t, p.Stop(t.Context()))
	require.NoError(t, p.Stop(t.Context()))
	require.ErrorIs(t, p.Start(t.Context()), ErrStopped)

	results, attempts, _, _, order, started, stopped := rec.snapshot()
	require.Len(t, results, 1)
	require.True(t, results[0].Wait)
	require.Equal(t, 1, results[0].Attempts)
	require.NoError(t, results[0].Err)
	require.False(t, results[0].Panicked)
	require.Len(t, attempts, 1)
	require.Equal(t, AttemptInfo{Processor: "lifecycle", Attempt: 1, MaxAttempts: 1}, attempts[0])
	require.Equal(t, 1, started)
	require.Equal(t, 1, stopped)
	require.Equal(t, []string{"processor_start", "task_finish", "processor_stop"}, order)
}

func testStartStopErrors(t *testing.T) {
	t.Parallel()

	cfg := testConfig("errors")
	cfg.Interval = time.Hour
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) { return true, nil })
	require.NoError(t, err)

	require.ErrorIs(t, p.Start(nil), ErrNilContext) //nolint:staticcheck // проверяем защиту от nil
	require.ErrorIs(t, p.Stop(nil), ErrNilContext)  //nolint:staticcheck // проверяем защиту от nil
	require.NoError(t, p.Stop(t.Context()))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = p.Start(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NotEqual(t, stateRunning, p.state)
}

func testParentContextCancellationStopsProcessor(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("parent-cancel")
	cfg.Interval = time.Hour
	started := make(chan struct{})
	handlerDone := make(chan struct{})
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		close(started)
		<-ctx.Done()
		close(handlerDone)
		return true, ctx.Err()
	}, WithObserver(rec))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, p.Start(ctx))

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	cancel()

	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handler context was not cancelled")
	}
	require.Eventually(t, func() bool {
		_, _, _, _, _, _, stopped := rec.snapshot()
		return stopped == 1
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.ErrorIs(t, p.Start(t.Context()), ErrStopped)
}

func testStopCancelsRunningHandler(t *testing.T) {
	t.Parallel()

	cfg := testConfig("stop-cancel")
	cfg.Interval = time.Hour
	cfg.Timeout = time.Hour
	started := make(chan struct{})
	handlerDone := make(chan struct{})
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		close(started)
		<-ctx.Done()
		close(handlerDone)
		return true, ctx.Err()
	})
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	stopCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.NoError(t, p.Stop(stopCtx))

	select {
	case <-handlerDone:
	default:
		t.Fatal("handler was not cancelled by Stop")
	}
}

func testStopTimeoutAndConcurrentStop(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("stop-timeout")
	cfg.Interval = time.Hour
	cfg.Timeout = time.Hour
	started := make(chan struct{})
	release := make(chan struct{})
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		close(started)
		<-release
		return true, nil
	}, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	stopCtx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel()
	err = p.Stop(stopCtx)
	require.ErrorIs(t, err, ErrShutdownTimeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Процессор продолжает завершаться в фоне; пока handler не отпущен,
	// StopProcessor ещё не вызван.
	_, _, _, _, _, _, stopped := rec.snapshot()
	require.Zero(t, stopped)

	// Несколько конкурентных Stop ждут одного завершения.
	const callers = 4
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Go(func() {
			errs <- p.Stop(t.Context())
		})
	}

	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	_, _, _, _, _, _, stopped = rec.snapshot()
	require.Equal(t, 1, stopped)
	require.NoError(t, p.Stop(t.Context()))
}

func testImmediateFirstRunAndWaitFalseRestart(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	cfg := testConfig("immediate")
	cfg.Interval = time.Hour
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return false, nil
	})
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		return calls.Load() >= 2
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))
}

func testWaitTrueRespectsInterval(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	cfg := testConfig("wait-true")
	cfg.Interval = 80 * time.Millisecond
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return true, nil
	})
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		return calls.Load() >= 2
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))
}

func testConcurrencyStartsAllTicketsAndNeverExceedsLimit(t *testing.T) {
	t.Parallel()

	const concurrency = 3
	var (
		current       atomic.Int32
		maxConcurrent atomic.Int32
	)
	rec := newEventRecorder()
	cfg := testConfig("concurrency")
	cfg.Interval = 10 * time.Millisecond
	cfg.Concurrency = concurrency
	cfg.MaxAttempts = 1
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		cur := current.Add(1)
		defer current.Add(-1)
		for {
			old := maxConcurrent.Load()
			if cur <= old || maxConcurrent.CompareAndSwap(old, cur) {
				break
			}
		}
		select {
		case <-time.After(60 * time.Millisecond):
		case <-ctx.Done():
		}
		return true, nil
	}, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	// Независимые тикеты запускаются одновременно, а не по одному на тик.
	require.Eventually(t, func() bool {
		return maxConcurrent.Load() == concurrency
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.LessOrEqual(t, maxConcurrent.Load(), int32(concurrency))

	// Занятый тикет — нормальное ожидание, а не пропуск тика.
	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.Empty(t, skipped)
}

func testTicketsAreIndependent(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	fastRelaunched := make(chan struct{})

	cfg := testConfig("independent")
	cfg.Interval = 30 * time.Millisecond
	cfg.Concurrency = 2
	cfg.Timeout = time.Hour
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		switch calls.Add(1) {
		case 1:
			close(slowStarted)
			<-releaseSlow
		case 2:
			// Этот тикет завершится быстро и после cooldown должен
			// запустить следующую задачу, не дожидаясь медленного.
		case 3:
			close(fastRelaunched)
		}
		return true, nil
	})
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	select {
	case <-slowStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("slow task did not start")
	}
	select {
	case <-fastRelaunched:
	case <-time.After(2 * time.Second):
		t.Fatal("fast ticket was blocked by the slow ticket")
	}

	close(releaseSlow)
	require.NoError(t, p.Stop(t.Context()))
}

func testWaitFalseReuseTicketImmediately(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	cfg := testConfig("reuse-ticket")
	cfg.Interval = time.Hour
	cfg.Concurrency = 2
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return false, nil
	})
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		return calls.Load() >= 4
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))
}

func testEnableCheckedForEachReadyTicket(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	var (
		enableCalls atomic.Int32
		started     atomic.Int32
	)
	cfg := testConfig("enable-tickets")
	cfg.Interval = time.Hour
	cfg.Concurrency = 4
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		started.Add(1)
		<-ctx.Done()
		return true, ctx.Err()
	}, WithObserver(rec), WithEnable(func(context.Context) (bool, error) {
		enableCalls.Add(1)
		return true, nil
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		return started.Load() == 4
	}, time.Second, 5*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	require.Equal(t, int32(4), enableCalls.Load())
	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.Empty(t, skipped)
}

func testEnableDisabledCoolsDownEachReadyTicket(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	var (
		enableCalls  atomic.Int32
		handlerCalls atomic.Int32
	)
	cfg := testConfig("enable-tickets-disabled")
	cfg.Interval = 500 * time.Millisecond
	cfg.Concurrency = 3
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		handlerCalls.Add(1)
		return true, nil
	}, WithObserver(rec), WithEnable(func(context.Context) (bool, error) {
		enableCalls.Add(1)
		return false, nil
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		_, _, _, skipped, _, _, _ := rec.snapshot()
		return len(skipped) == 3
	}, time.Second, 5*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	require.Zero(t, handlerCalls.Load())
	require.Equal(t, int32(3), enableCalls.Load())
	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.Len(t, skipped, 3)
	for _, info := range skipped {
		require.Equal(t, SkipInfo{Processor: "enable-tickets-disabled", Reason: SkipReasonDisabled}, info)
	}
}

func testHandlerPanicRecovered(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("panic")
	cfg.Interval = 50 * time.Millisecond
	cfg.MaxAttempts = 3
	var calls atomic.Int32
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		panic("boom")
	}, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		return calls.Load() >= 2
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	results, attempts, attemptErrs, _, _, _, _ := rec.snapshot()
	require.NotEmpty(t, results)
	require.True(t, results[0].Panicked)
	require.True(t, results[0].Wait)
	require.Equal(t, 1, results[0].Attempts)
	var panicErr *PanicError
	require.ErrorAs(t, results[0].Err, &panicErr)
	require.Equal(t, "boom", panicErr.Value)
	require.NotEmpty(t, panicErr.Stack)
	require.Contains(t, panicErr.Error(), "panic: boom")
	require.Len(t, attempts, len(results))
	require.Len(t, attemptErrs, len(attempts))
	require.ErrorAs(t, attemptErrs[0], &panicErr)
}

func testPanicErrorUnwrap(t *testing.T) {
	t.Parallel()

	root := errors.New("inner")
	pe := &PanicError{Value: root}
	require.ErrorIs(t, pe, root)
	require.Equal(t, "panic: inner", pe.Error())

	var nilErr *PanicError
	require.Equal(t, "panic: <nil>", nilErr.Error())
	require.NoError(t, nilErr.Unwrap())
}

func testMaxAttemptsExact(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("max-attempts")
	cfg.Interval = time.Hour
	cfg.MaxAttempts = 3
	cfg.RetryDelay = 5 * time.Millisecond
	cfg.RetryMaxDelay = time.Second
	expected := errors.New("always fails")
	var calls atomic.Int32
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return true, expected
	}, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		results, _, _, _, _, _, _ := rec.snapshot()
		return len(results) == 1
	}, 2*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	require.Equal(t, int32(3), calls.Load())
	results, attempts, attemptErrs, _, _, _, _ := rec.snapshot()
	require.Len(t, results, 1)
	require.Equal(t, 3, results[0].Attempts)
	require.ErrorIs(t, results[0].Err, expected)
	require.True(t, results[0].Wait)
	require.False(t, results[0].Panicked)
	require.Len(t, attempts, 3)
	for i, info := range attempts {
		require.Equal(t, i+1, info.Attempt)
		require.Equal(t, 3, info.MaxAttempts)
	}
	require.Len(t, attemptErrs, 3)
	for _, err := range attemptErrs {
		require.ErrorIs(t, err, expected)
	}
}

func testRetryIfStopsRetries(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	permanent := errors.New("permanent")
	cfg := testConfig("retry-if")
	cfg.Interval = time.Hour
	cfg.MaxAttempts = 5
	cfg.RetryDelay = time.Millisecond
	cfg.RetryMaxDelay = time.Second
	var calls atomic.Int32
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return true, permanent
	}, WithObserver(rec), WithRetryIf(func(err error) bool {
		return !errors.Is(err, permanent)
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		results, _, _, _, _, _, _ := rec.snapshot()
		return len(results) == 1
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	results, attempts, _, _, _, _, _ := rec.snapshot()
	require.Equal(t, int32(1), calls.Load())
	require.Len(t, results, 1)
	require.Equal(t, 1, results[0].Attempts)
	require.ErrorIs(t, results[0].Err, permanent)
	require.Len(t, attempts, 1)
}

func testRetryBackoffExponential(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("backoff")
	cfg.Interval = time.Hour
	cfg.MaxAttempts = 3
	cfg.RetryDelay = 25 * time.Millisecond
	cfg.RetryMaxDelay = time.Second
	var (
		mu    sync.Mutex
		times []time.Time
	)
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		return true, errors.New("fail")
	}, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(times) == 3
	}, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, times, 3)
	require.GreaterOrEqual(t, times[1].Sub(times[0]), 20*time.Millisecond)
	require.GreaterOrEqual(t, times[2].Sub(times[1]), 45*time.Millisecond)
}

func testRetryDelayCalculation(t *testing.T) {
	t.Parallel()

	cfg := testConfig("delay")
	cfg.RetryDelay = 10 * time.Millisecond
	cfg.RetryMaxDelay = 50 * time.Millisecond
	cfg.RetryJitter = 0
	p := &Processor{config: cfg}

	require.Equal(t, 10*time.Millisecond, p.retryDelay(1))
	require.Equal(t, 20*time.Millisecond, p.retryDelay(2))
	require.Equal(t, 40*time.Millisecond, p.retryDelay(3))
	require.Equal(t, 50*time.Millisecond, p.retryDelay(4))
	require.Equal(t, 50*time.Millisecond, p.retryDelay(100))

	cfg.RetryDelay = 0
	p = &Processor{config: cfg}
	require.Zero(t, p.retryDelay(1))

	cfg.RetryDelay = 100 * time.Millisecond
	cfg.RetryMaxDelay = time.Second
	cfg.RetryJitter = 0.5
	p = &Processor{config: cfg}
	for range 100 {
		delay := p.retryDelay(1)
		require.GreaterOrEqual(t, delay, 50*time.Millisecond)
		require.LessOrEqual(t, delay, 100*time.Millisecond)
	}
}

func testRetryCancelledDuringBackoff(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("backoff-cancel")
	cfg.Interval = time.Hour
	cfg.MaxAttempts = 3
	cfg.RetryDelay = 5 * time.Second
	cfg.RetryMaxDelay = 10 * time.Second
	first := make(chan struct{})
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		close(first)
		return true, errors.New("fail")
	}, WithObserver(rec))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, p.Start(ctx))
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	cancel()
	stopCtx, stopCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer stopCancel()
	require.NoError(t, p.Stop(stopCtx))

	results, attempts, _, _, _, _, _ := rec.snapshot()
	require.Len(t, results, 1)
	require.Equal(t, 1, results[0].Attempts)
	require.ErrorIs(t, results[0].Err, context.Canceled)
	require.Len(t, attempts, 1)
}

func testAttemptTimeoutCancelsHandler(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("timeout")
	cfg.Interval = time.Hour
	cfg.MaxAttempts = 1
	cfg.Timeout = 50 * time.Millisecond
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		<-ctx.Done()
		return true, ctx.Err()
	}, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		results, _, _, _, _, _, _ := rec.snapshot()
		return len(results) == 1
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	results, _, attemptErrs, _, _, _, _ := rec.snapshot()
	require.ErrorIs(t, results[0].Err, context.DeadlineExceeded)
	require.Len(t, attemptErrs, 1)
	require.ErrorIs(t, attemptErrs[0], context.DeadlineExceeded)
}

func testObserverContextPropagationAndNilFallbacks(t *testing.T) {
	t.Parallel()

	type ctxKey string
	const (
		taskKey    ctxKey = "task"
		attemptKey ctxKey = "attempt"
	)

	var (
		mu      sync.Mutex
		seen    []string
		infoErr error
	)
	obs := observerFuncs{
		startTask: func(ctx context.Context, info TaskInfo) (context.Context, func(TaskResult)) {
			if info.Processor != "ctx-propagate" {
				mu.Lock()
				infoErr = errors.New("unexpected processor name in TaskInfo")
				mu.Unlock()
			}
			return context.WithValue(ctx, taskKey, "from-task"), func(TaskResult) {}
		},
		startAttempt: func(ctx context.Context, info AttemptInfo) (context.Context, func(error)) {
			if info.Attempt != 1 {
				mu.Lock()
				infoErr = errors.New("unexpected attempt number in AttemptInfo")
				mu.Unlock()
			}
			return context.WithValue(ctx, attemptKey, "from-attempt"), nil
		},
	}
	cfg := testConfig("ctx-propagate")
	cfg.Interval = time.Hour
	done := make(chan struct{})
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		taskVal, _ := ctx.Value(taskKey).(string)
		attemptVal, _ := ctx.Value(attemptKey).(string)
		mu.Lock()
		seen = append(seen, taskVal, attemptVal)
		mu.Unlock()
		close(done)
		return true, nil
	}, WithObserver(obs))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.WithValue(t.Context(), ctxKey("root"), "root-value")))

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not run")
	}
	require.NoError(t, p.Stop(t.Context()))

	mu.Lock()
	defer mu.Unlock()
	require.NoError(t, infoErr)
	require.Equal(t, []string{"from-task", "from-attempt"}, seen)
}

type observerFuncs struct {
	NopObserver
	startTask    func(context.Context, TaskInfo) (context.Context, func(TaskResult))
	startAttempt func(context.Context, AttemptInfo) (context.Context, func(error))
}

func (o observerFuncs) StartTask(ctx context.Context, info TaskInfo) (context.Context, func(TaskResult)) {
	if o.startTask != nil {
		return o.startTask(ctx, info)
	}
	return NopObserver{}.StartTask(ctx, info)
}

func (o observerFuncs) StartAttempt(ctx context.Context, info AttemptInfo) (context.Context, func(error)) {
	if o.startAttempt != nil {
		return o.startAttempt(ctx, info)
	}
	return NopObserver{}.StartAttempt(ctx, info)
}

func testObserverNilContextReplaced(t *testing.T) {
	t.Parallel()

	var finished atomic.Bool
	obs := observerFuncs{
		startTask: func(context.Context, TaskInfo) (context.Context, func(TaskResult)) {
			return nil, func(TaskResult) { finished.Store(true) }
		},
		startAttempt: func(context.Context, AttemptInfo) (context.Context, func(error)) {
			return nil, nil
		},
	}
	cfg := testConfig("nil-ctx")
	cfg.Interval = time.Hour
	gotCtx := make(chan context.Context, 1)
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		gotCtx <- ctx
		return true, nil
	}, WithObserver(obs))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))
	observed := <-gotCtx
	require.NoError(t, p.Stop(t.Context()))

	require.NotNil(t, observed)
	require.True(t, finished.Load())
}

func testHandlerReceivesStartContextValues(t *testing.T) {
	t.Parallel()

	type key struct{}
	got := make(chan any, 1)
	cfg := testConfig("values")
	cfg.Interval = time.Hour
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		got <- ctx.Value(key{})
		return true, nil
	})
	require.NoError(t, err)
	require.NoError(t, p.Start(context.WithValue(t.Context(), key{}, "value")))
	select {
	case value := <-got:
		require.Equal(t, "value", value)
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not run")
	}
	require.NoError(t, p.Stop(t.Context()))
}

func testEnableDisabledSkipsHandler(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	var calls atomic.Int32
	cfg := testConfig("disabled")
	cfg.Interval = 15 * time.Millisecond
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return true, nil
	}, WithObserver(rec), WithEnable(func(context.Context) (bool, error) {
		return false, nil
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		_, _, _, skipped, _, _, _ := rec.snapshot()
		return len(skipped) >= 1
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.Zero(t, calls.Load())

	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.NotEmpty(t, skipped)
	for _, info := range skipped {
		require.Equal(t, SkipInfo{Processor: "disabled", Reason: SkipReasonDisabled}, info)
	}
}

func testEnableErrorSkipsHandler(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	enableErr := errors.New("feature flag unavailable")
	var calls atomic.Int32
	cfg := testConfig("enable-error")
	cfg.Interval = 15 * time.Millisecond
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return true, nil
	}, WithObserver(rec), WithEnable(func(context.Context) (bool, error) {
		return false, enableErr
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		_, _, _, skipped, _, _, _ := rec.snapshot()
		return len(skipped) >= 1
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.Zero(t, calls.Load())

	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.NotEmpty(t, skipped)
	require.Equal(t, SkipReasonEnableError, skipped[0].Reason)
	require.ErrorIs(t, skipped[0].Err, enableErr)
}

func testEnablePanicRecovered(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	var calls atomic.Int32
	cfg := testConfig("enable-panic")
	cfg.Interval = 15 * time.Millisecond
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return true, nil
	}, WithObserver(rec), WithEnable(func(context.Context) (bool, error) {
		panic("enable boom")
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		_, _, _, skipped, _, _, _ := rec.snapshot()
		return len(skipped) >= 1
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.Zero(t, calls.Load())

	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.NotEmpty(t, skipped)
	require.Equal(t, SkipReasonEnableError, skipped[0].Reason)
	var panicErr *PanicError
	require.ErrorAs(t, skipped[0].Err, &panicErr)
	require.Equal(t, "enable boom", panicErr.Value)
	require.NotEmpty(t, panicErr.Stack)
}

func testEnableCheckedBeforeImmediateRestart(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	var (
		enableCalls  atomic.Int32
		handlerCalls atomic.Int32
	)
	cfg := testConfig("enable-restart")
	cfg.Interval = time.Hour
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		handlerCalls.Add(1)
		return false, nil
	}, WithObserver(rec), WithEnable(func(context.Context) (bool, error) {
		return enableCalls.Add(1) == 1, nil
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		_, _, _, skipped, _, _, _ := rec.snapshot()
		return len(skipped) == 1 && skipped[0].Reason == SkipReasonDisabled
	}, time.Second, 5*time.Millisecond)

	time.Sleep(20 * time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))
	require.Equal(t, int32(1), handlerCalls.Load())
	require.Equal(t, int32(2), enableCalls.Load())
}

func testEnableReceivesStartContext(t *testing.T) {
	t.Parallel()

	type key struct{}
	cfg := testConfig("enable-ctx")
	cfg.Interval = time.Hour
	seen := make(chan any, 1)
	done := make(chan struct{})
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		close(done)
		return true, nil
	}, WithEnable(func(ctx context.Context) (bool, error) {
		seen <- ctx.Value(key{})
		return true, nil
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(context.WithValue(t.Context(), key{}, "value")))

	select {
	case value := <-seen:
		require.Equal(t, "value", value)
	case <-time.After(2 * time.Second):
		t.Fatal("enable check did not run")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not run")
	}
	require.NoError(t, p.Stop(t.Context()))
}

func testEnableNotCalledWhileTicketsAreRunning(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	var enableCalls atomic.Int32
	started := make(chan struct{}, 1)
	cfg := testConfig("enable-running")
	cfg.Interval = 10 * time.Millisecond
	cfg.Concurrency = 2
	cfg.Timeout = time.Hour
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return true, ctx.Err()
	}, WithObserver(rec), WithEnable(func(context.Context) (bool, error) {
		enableCalls.Add(1)
		return true, nil
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	time.Sleep(30 * time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.Equal(t, int32(2), enableCalls.Load())
	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.Empty(t, skipped)
}

func testPermanentError(t *testing.T) {
	t.Parallel()

	root := errors.New("root")
	require.NoError(t, Permanent(nil))
	require.False(t, IsPermanent(nil))
	require.False(t, IsPermanent(root))

	marked := Permanent(root)
	require.True(t, IsPermanent(marked))
	require.True(t, IsPermanent(fmt.Errorf("wrapped: %w", marked)))
	require.ErrorIs(t, marked, root)
	require.Equal(t, "root", marked.Error())
	require.Same(t, marked, Permanent(marked))
}

func testPermanentErrorStopsRetries(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	root := errors.New("bad input")
	cfg := testConfig("permanent")
	cfg.Interval = time.Hour
	cfg.MaxAttempts = 5
	cfg.RetryDelay = time.Millisecond
	cfg.RetryMaxDelay = time.Second
	var (
		calls        atomic.Int32
		predicateHit atomic.Int32
	)
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		calls.Add(1)
		return true, Permanent(root)
	}, WithObserver(rec), WithRetryIf(func(error) bool {
		predicateHit.Add(1)
		return true
	}))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		results, _, _, _, _, _, _ := rec.snapshot()
		return len(results) == 1
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	results, _, _, _, _, _, _ := rec.snapshot()
	require.Equal(t, int32(1), calls.Load())
	require.Zero(t, predicateHit.Load())
	require.Equal(t, 1, results[0].Attempts)
	require.ErrorIs(t, results[0].Err, root)
	require.True(t, IsPermanent(results[0].Err))
	require.True(t, results[0].Wait)
}

func testTaskTimeoutStopsRetries(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	cfg := testConfig("task-timeout")
	cfg.Interval = time.Hour
	cfg.MaxAttempts = 3
	cfg.Timeout = time.Hour
	cfg.TaskTimeout = 40 * time.Millisecond
	cfg.RetryDelay = 200 * time.Millisecond
	cfg.RetryMaxDelay = time.Second
	var calls atomic.Int32
	started := time.Now()
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		calls.Add(1)
		<-ctx.Done()
		return true, ctx.Err()
	}, WithObserver(rec))
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))

	require.Eventually(t, func() bool {
		results, _, _, _, _, _, _ := rec.snapshot()
		return len(results) == 1
	}, time.Second, 5*time.Millisecond)
	require.NoError(t, p.Stop(t.Context()))

	results, attempts, _, _, _, _, _ := rec.snapshot()
	require.Less(t, time.Since(started), time.Second)
	require.Equal(t, int32(1), calls.Load())
	require.Len(t, results, 1)
	require.Equal(t, 1, results[0].Attempts)
	require.ErrorIs(t, results[0].Err, context.DeadlineExceeded)
	require.True(t, results[0].Wait)
	require.Len(t, attempts, 1)
}

type panicOnObserver struct {
	NopObserver
	panicMethod string
}

func (o panicOnObserver) panicIf(method string) {
	if o.panicMethod == method {
		panic(method + " panic")
	}
}

func (o panicOnObserver) StartProcessor(_ context.Context, _ ProcessorInfo) {
	o.panicIf("StartProcessor")
}

func (o panicOnObserver) StopProcessor(_ context.Context, _ ProcessorInfo) {
	o.panicIf("StopProcessor")
}

func (o panicOnObserver) StartTask(ctx context.Context, _ TaskInfo) (context.Context, func(TaskResult)) {
	o.panicIf("StartTask")
	return ctx, func(TaskResult) { o.panicIf("FinishTask") }
}

func (o panicOnObserver) StartAttempt(ctx context.Context, _ AttemptInfo) (context.Context, func(error)) {
	o.panicIf("StartAttempt")
	return ctx, func(error) { o.panicIf("FinishAttempt") }
}

func (o panicOnObserver) TaskSkipped(_ context.Context, _ SkipInfo) {
	o.panicIf("TaskSkipped")
}

func testObserverPanicsAreRecovered(t *testing.T) {
	t.Parallel()

	methods := []string{
		"StartProcessor",
		"StartTask",
		"StartAttempt",
		"FinishAttempt",
		"FinishTask",
		"TaskSkipped",
		"StopProcessor",
	}
	for _, method := range methods {
		t.Run(method, func(t *testing.T) {
			t.Parallel()

			panics := make(chan ObserverPanicInfo, 16)
			handlerDone := make(chan struct{}, 1)
			cfg := testConfig("observer-panic-" + method)
			cfg.Interval = time.Hour
			opts := []Option{
				WithObserver(panicOnObserver{panicMethod: method}),
				WithObserverPanicHandler(func(_ context.Context, info ObserverPanicInfo) {
					panics <- info
				}),
			}
			if method == "TaskSkipped" {
				opts = append(opts, WithEnable(func(context.Context) (bool, error) {
					return false, nil
				}))
			}
			p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
				select {
				case handlerDone <- struct{}{}:
				default:
				}
				return true, nil
			}, opts...)
			require.NoError(t, err)
			require.NoError(t, p.Start(t.Context()))

			if method == "StopProcessor" {
				require.NoError(t, p.Stop(t.Context()))
			}
			select {
			case info := <-panics:
				require.Equal(t, cfg.Name, info.Processor)
				require.Equal(t, method, info.Method)
				require.NotNil(t, info.Panic)
				require.Equal(t, method+" panic", info.Panic.Value)
				require.NotEmpty(t, info.Panic.Stack)
			case <-time.After(2 * time.Second):
				t.Fatalf("panic in %s was not reported", method)
			}

			if method == "TaskSkipped" {
				require.NoError(t, p.Stop(t.Context()))
				return
			}
			if method != "StopProcessor" {
				select {
				case <-handlerDone:
				case <-time.After(2 * time.Second):
					t.Fatal("handler did not run after observer panic")
				}
				require.NoError(t, p.Stop(t.Context()))
			}
		})
	}
}

func testObserverPanicHandlerPanicIsSwallowed(t *testing.T) {
	t.Parallel()

	handlerDone := make(chan struct{})
	cfg := testConfig("observer-panic-handler")
	cfg.Interval = time.Hour
	p, err := NewPeriodTask(cfg, func(context.Context) (bool, error) {
		close(handlerDone)
		return true, nil
	},
		WithObserver(panicOnObserver{panicMethod: "StartProcessor"}),
		WithObserverPanicHandler(func(context.Context, ObserverPanicInfo) {
			panic("panic handler boom")
		}),
	)
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context()))
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not run")
	}
	require.NoError(t, p.Stop(t.Context()))
}

func TestLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("start and stop", testStartStopLifecycle)
	t.Run("start and stop errors", testStartStopErrors)
	t.Run("parent context cancellation", testParentContextCancellationStopsProcessor)
	t.Run("stop cancels running handler", testStopCancelsRunningHandler)
	t.Run("stop timeout and concurrent stop", testStopTimeoutAndConcurrentStop)
}

func TestScheduling(t *testing.T) {
	t.Parallel()

	t.Run("wait false restarts immediately", testImmediateFirstRunAndWaitFalseRestart)
	t.Run("wait true respects interval", testWaitTrueRespectsInterval)
	t.Run("concurrency starts all tickets", testConcurrencyStartsAllTicketsAndNeverExceedsLimit)
	t.Run("tickets are independent", testTicketsAreIndependent)
	t.Run("wait false reuses ticket", testWaitFalseReuseTicketImmediately)
}

func TestEnable(t *testing.T) {
	t.Parallel()

	t.Run("checked for each ready ticket", testEnableCheckedForEachReadyTicket)
	t.Run("disabled cools down each ready ticket", testEnableDisabledCoolsDownEachReadyTicket)
	t.Run("disabled skips handler", testEnableDisabledSkipsHandler)
	t.Run("error skips handler", testEnableErrorSkipsHandler)
	t.Run("panic is recovered", testEnablePanicRecovered)
	t.Run("checked before immediate restart", testEnableCheckedBeforeImmediateRestart)
	t.Run("receives start context", testEnableReceivesStartContext)
	t.Run("not called while tickets are running", testEnableNotCalledWhileTicketsAreRunning)
}

func TestRetriesAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("handler panic is recovered", testHandlerPanicRecovered)
	t.Run("panic error unwrap", testPanicErrorUnwrap)
	t.Run("max attempts exact", testMaxAttemptsExact)
	t.Run("retry if stops retries", testRetryIfStopsRetries)
	t.Run("retry backoff is exponential", testRetryBackoffExponential)
	t.Run("retry delay calculation", testRetryDelayCalculation)
	t.Run("retry is cancelled during backoff", testRetryCancelledDuringBackoff)
	t.Run("attempt timeout cancels handler", testAttemptTimeoutCancelsHandler)
	t.Run("permanent error", testPermanentError)
	t.Run("permanent error stops retries", testPermanentErrorStopsRetries)
	t.Run("task timeout stops retries", testTaskTimeoutStopsRetries)
}

func TestObserver(t *testing.T) {
	t.Parallel()

	t.Run("context propagation and nil fallbacks", testObserverContextPropagationAndNilFallbacks)
	t.Run("nil context replaced", testObserverNilContextReplaced)
	t.Run("handler receives start context values", testHandlerReceivesStartContextValues)
	t.Run("observer panics are recovered", testObserverPanicsAreRecovered)
	t.Run("observer panic handler panic is swallowed", testObserverPanicHandlerPanicIsSwallowed)
}
