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

func TestStartStopLifecycle(t *testing.T) {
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

func TestStartStopErrors(t *testing.T) {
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

func TestParentContextCancellationStopsProcessor(t *testing.T) {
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

func TestStopCancelsRunningHandler(t *testing.T) {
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

func TestStopTimeoutAndConcurrentStop(t *testing.T) {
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

func TestImmediateFirstRunAndWaitFalseRestart(t *testing.T) {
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

func TestWaitTrueRespectsInterval(t *testing.T) {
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

func TestConcurrencyLimitAndSkippedEvents(t *testing.T) {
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

	require.Eventually(t, func() bool {
		return maxConcurrent.Load() >= 2
	}, time.Second, 5*time.Millisecond)
	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.Eventually(t, func() bool {
		_, _, _, skipped, _, _, _ = rec.snapshot()
		return len(skipped) > 0
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.LessOrEqual(t, maxConcurrent.Load(), int32(concurrency))
	_, _, _, skipped, _, _, _ = rec.snapshot()
	require.NotEmpty(t, skipped)
	require.Equal(t, SkipInfo{Processor: "concurrency", Reason: SkipReasonConcurrencyLimit}, skipped[0])
}

func TestHandlerPanicRecovered(t *testing.T) {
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

func TestPanicErrorUnwrap(t *testing.T) {
	t.Parallel()

	root := errors.New("inner")
	pe := &PanicError{Value: root}
	require.ErrorIs(t, pe, root)
	require.Equal(t, "panic: inner", pe.Error())

	var nilErr *PanicError
	require.Equal(t, "panic: <nil>", nilErr.Error())
	require.NoError(t, nilErr.Unwrap())
}

func TestMaxAttemptsExact(t *testing.T) {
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

func TestRetryIfStopsRetries(t *testing.T) {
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

func TestRetryBackoffExponential(t *testing.T) {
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

func TestRetryDelayCalculation(t *testing.T) {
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

func TestRetryCancelledDuringBackoff(t *testing.T) {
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

func TestAttemptTimeoutCancelsHandler(t *testing.T) {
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

func TestObserverContextPropagationAndNilFallbacks(t *testing.T) {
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

func TestObserverNilContextReplaced(t *testing.T) {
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

func TestHandlerReceivesStartContextValues(t *testing.T) {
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

func TestEnableDisabledSkipsHandler(t *testing.T) {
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

func TestEnableErrorSkipsHandler(t *testing.T) {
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

func TestEnablePanicRecovered(t *testing.T) {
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

func TestEnableCheckedBeforeImmediateRestart(t *testing.T) {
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

func TestEnableReceivesStartContext(t *testing.T) {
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

func TestEnableNotCalledWhenConcurrencyFull(t *testing.T) {
	t.Parallel()

	rec := newEventRecorder()
	var enableCalls atomic.Int32
	started := make(chan struct{})
	cfg := testConfig("enable-concurrency")
	cfg.Interval = 10 * time.Millisecond
	cfg.Concurrency = 1
	cfg.Timeout = time.Hour
	p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
		close(started)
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
	require.Eventually(t, func() bool {
		_, _, _, skipped, _, _, _ := rec.snapshot()
		return len(skipped) >= 1
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, p.Stop(t.Context()))
	require.Equal(t, int32(1), enableCalls.Load())
	_, _, _, skipped, _, _, _ := rec.snapshot()
	require.Equal(t, SkipReasonConcurrencyLimit, skipped[0].Reason)
}
