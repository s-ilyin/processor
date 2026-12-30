package processor

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"
)

// Ошибки жизненного цикла и конфигурации процессора.
var (
	// ErrNilHandler возвращается конструктором при nil-handler.
	ErrNilHandler = errors.New("processor: nil handler")
	// ErrNilContext возвращается Start/Stop при nil-контексте.
	ErrNilContext = errors.New("processor: nil context")
	// ErrAlreadyStarted возвращается при повторном Start.
	ErrAlreadyStarted = errors.New("processor: already started")
	// ErrStopped возвращается при Start после остановки процессора.
	ErrStopped = errors.New("processor: stopped")
	// ErrShutdownTimeout возвращается Stop, если остановка не уложилась в
	// дедлайн переданного контекста. Процессор при этом продолжает
	// завершаться в фоне и вызывает Observer.StopProcessor после остановки
	// всех задач.
	ErrShutdownTimeout = errors.New("processor: shutdown timeout")
)

// HandlerFunc — функция задачи. Возвращает wait (планировать следующую задачу
// через Interval) и ошибку. При ошибке после исчерпания попыток или панике
// следующая задача всегда планируется через Interval.
type HandlerFunc func(ctx context.Context) (wait bool, err error)

type lifecycleState uint8

const (
	stateNew lifecycleState = iota
	stateRunning
	stateStopping
	stateStopped
)

// Processor — периодический процессор задач.
type Processor struct {
	mu       sync.Mutex
	state    lifecycleState
	config   Config
	observer Observer
	fn       HandlerFunc
	retryIf  func(error) bool
	enable   func(context.Context) (bool, error)

	cancel context.CancelFunc
	done   chan struct{}
	wg     sync.WaitGroup
}

// scheduler хранит состояние event loop. Поля принадлежат единственной
// горутине loop и не требуют синхронизации.
type scheduler struct {
	processor   *Processor
	active      int
	completions chan TaskResult
}

// NewPeriodTask создаёт процессор периодических задач.
//
// Конфигурация и handler валидируются; при ошибке возвращается ошибка без
// запуска горутин и без регистрации метрик.
func NewPeriodTask(c Config, fn HandlerFunc, opts ...Option) (*Processor, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if fn == nil {
		return nil, fmt.Errorf("%w: processor %s", ErrNilHandler, c.Name)
	}

	o := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	observer := o.observer
	if observer == nil {
		observer = NopObserver{}
	}
	retryIf := o.retryIf
	if retryIf == nil {
		retryIf = func(error) bool { return true }
	}

	return &Processor{
		state:    stateNew,
		config:   c,
		observer: observer,
		fn:       fn,
		retryIf:  retryIf,
		enable:   o.enable,
	}, nil
}

// Start запускает event loop и планирует немедленный первый запуск задачи.
//
// Start можно вызвать только один раз. При отмене ctx процессор
// останавливается так же, как при вызове Stop: event loop завершается,
// выполняющиеся handler'ы получают отменённый контекст, а после завершения
// всех задач вызывается Observer.StopProcessor.
func (p *Processor) Start(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: processor %s", ErrNilContext, p.config.Name)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("processor %s: start: %w", p.config.Name, err)
	}

	p.mu.Lock()
	switch p.state {
	case stateRunning, stateStopping:
		p.mu.Unlock()
		return fmt.Errorf("%w: processor %s", ErrAlreadyStarted, p.config.Name)
	case stateStopped:
		p.mu.Unlock()
		return fmt.Errorf("%w: processor %s", ErrStopped, p.config.Name)
	case stateNew:
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	p.state = stateRunning
	p.cancel = cancel
	p.done = done
	p.wg.Add(1) // event loop
	p.mu.Unlock()

	p.observer.StartProcessor(ctx, ProcessorInfo{Name: p.config.Name})

	go p.run(runCtx)
	go p.finishShutdown(runCtx, done)

	return nil
}

// Stop инициирует остановку процессора и ждёт завершения event loop и всех
// выполняющихся задач либо дедлайна ctx. Остановка идемпотентна: повторные и
// конкурентные вызовы ждут одного и того же завершения. Если ctx истёк
// раньше, возвращается ErrShutdownTimeout (обёрнутый вместе с ctx.Err());
// процессор продолжает завершаться в фоне.
func (p *Processor) Stop(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: processor %s", ErrNilContext, p.config.Name)
	}

	p.mu.Lock()
	switch p.state {
	case stateNew, stateStopped:
		p.mu.Unlock()
		return nil
	case stateRunning:
		p.state = stateStopping
	case stateStopping:
	}
	done := p.done
	cancel := p.cancel
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: processor %s: %w", ErrShutdownTimeout, p.config.Name, ctx.Err())
	}
}

// finishShutdown ждёт отмены внутреннего контекста, завершения event loop и
// всех задач, после чего уведомляет Observer и закрывает done.
func (p *Processor) finishShutdown(ctx context.Context, done chan struct{}) {
	<-ctx.Done()
	p.wg.Wait()

	p.observer.StopProcessor(context.WithoutCancel(ctx), ProcessorInfo{Name: p.config.Name})

	p.mu.Lock()
	p.state = stateStopped
	p.cancel = nil
	close(done)
	p.mu.Unlock()
}

// run — event loop процессора. Только эта горутина управляет таймером и
// счётчиком активных задач, поэтому семафор и отдельный канал освобождения
// слотов не нужны.
func (p *Processor) run(ctx context.Context) {
	defer p.wg.Done()

	s := scheduler{
		processor:   p,
		completions: make(chan TaskResult, p.config.Concurrency),
	}
	s.loop(ctx)
}

func (s *scheduler) loop(ctx context.Context) {
	schedule := time.NewTimer(0) // первый запуск сразу после Start
	defer schedule.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-schedule.C:
			schedule.Reset(s.processor.config.Interval)
			s.tryLaunchTask(ctx)
		case result := <-s.completions:
			s.active--
			if ctx.Err() != nil {
				return
			}
			if result.Wait {
				schedule.Reset(s.processor.config.Interval)
			} else {
				s.tryLaunchTask(ctx)
			}
		}
	}
}

// tryLaunchTask проверяет лимит конкурентности и WithEnable,
// после чего запускает задачу.
func (s *scheduler) tryLaunchTask(ctx context.Context) {
	p := s.processor
	if ctx.Err() != nil {
		return
	}
	if s.active >= p.config.Concurrency {
		s.notifySkipped(ctx, SkipReasonConcurrencyLimit, nil)
		return
	}
	if p.enable != nil {
		enabled, err := invokeEnable(ctx, p.enable)
		if err != nil {
			s.notifySkipped(ctx, SkipReasonEnableError, err)
			return
		}
		if !enabled {
			s.notifySkipped(ctx, SkipReasonDisabled, nil)
			return
		}
	}

	s.active++
	completions := s.completions
	p.wg.Go(func() {
		result := p.executeTask(ctx)
		select {
		case completions <- result:
			// Передаём результат в event loop: он уменьшит active и
			// запланирует следующий запуск или паузу.
		case <-ctx.Done():
			// Процессор останавливается: event loop уже не читает
			// completions, поэтому результат не отправляем.
		}
	})
}

func (s *scheduler) notifySkipped(ctx context.Context, reason SkipReason, err error) {
	s.processor.observer.TaskSkipped(ctx, SkipInfo{
		Processor: s.processor.config.Name,
		Reason:    reason,
		Err:       err,
	})
}

// executeTask выполняет одну задачу со всеми попытками и уведомляет Observer.
func (p *Processor) executeTask(ctx context.Context) TaskResult {
	taskCtx, finishTask := p.startTask(ctx, TaskInfo{Processor: p.config.Name})

	var result TaskResult
	defer func() {
		finishTask(result)
	}()

	wait, attempts, err := p.executeWithRetry(taskCtx)
	result.Wait = wait
	result.Attempts = attempts
	result.Err = err
	if err != nil {
		var panicErr *PanicError
		result.Panicked = errors.As(err, &panicErr)
	}
	return result
}

// executeWithRetry выполняет handler с повторами и экспоненциально растущей
// задержкой (с ограничением RetryMaxDelay и джиттером RetryJitter).
// Возвращает wait, фактическое число попыток и последнюю ошибку.
func (p *Processor) executeWithRetry(ctx context.Context) (wait bool, attempts int, err error) {
	for attempt := 1; attempt <= p.config.MaxAttempts; attempt++ {
		if attempt > 1 {
			delay := p.retryDelay(attempt - 1)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return true, attempts, fmt.Errorf("processor %s: canceled during retry: %w", p.config.Name, ctx.Err())
			case <-timer.C:
			}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return true, attempts, fmt.Errorf("processor %s: canceled before attempt: %w", p.config.Name, ctxErr)
		}

		attemptCtx, finishAttempt := p.startAttempt(ctx, AttemptInfo{
			Processor:   p.config.Name,
			Attempt:     attempt,
			MaxAttempts: p.config.MaxAttempts,
		})
		reqCtx, cancel := context.WithTimeout(attemptCtx, p.config.Timeout)
		handlerWait, panicErr, handlerErr := invokeHandler(reqCtx, p.fn)
		cancel()

		attempts = attempt
		if panicErr != nil {
			finishAttempt(panicErr)
			return true, attempts, panicErr
		}

		finishAttempt(handlerErr)
		if handlerErr == nil {
			return handlerWait, attempts, nil
		}

		err = handlerErr
		if attempt == p.config.MaxAttempts || !p.retryIf(handlerErr) {
			return true, attempts, err
		}
	}

	return true, attempts, err
}

func invokeEnable(ctx context.Context, fn func(context.Context) (bool, error)) (enabled bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{
				Value: r,
				Stack: debug.Stack(),
			}
		}
	}()

	return fn(ctx)
}

func invokeHandler(ctx context.Context, fn HandlerFunc) (wait bool, panicErr *PanicError, err error) {
	defer func() {
		if r := recover(); r != nil {
			panicErr = &PanicError{
				Value: r,
				Stack: debug.Stack(),
			}
		}
	}()

	wait, err = fn(ctx)
	return wait, nil, err
}

// retryDelay вычисляет задержку перед повтором с номером retryNumber (1 —
// первый повтор после первой неудачной попытки).
func (p *Processor) retryDelay(retryNumber int) time.Duration {
	base := p.config.RetryDelay
	if base <= 0 {
		return 0
	}

	maxDelay := p.config.RetryMaxDelay
	delay := base
	for i := 1; i < retryNumber && delay < maxDelay; i++ {
		if delay > maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	if delay > maxDelay {
		delay = maxDelay
	}

	if p.config.RetryJitter > 0 && delay > 0 {
		//nolint:gosec // jitter не требует криптографически стойкого генератора
		factor := 1 - p.config.RetryJitter*rand.Float64()
		delay = time.Duration(float64(delay) * factor)
	}
	return delay
}
