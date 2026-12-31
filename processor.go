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

type permanentError struct {
	err error
}

func (e *permanentError) Error() string {
	return e.err.Error()
}

func (e *permanentError) Unwrap() error {
	return e.err
}

// Permanent помечает ошибку как неретраибельную. Процессор не повторяет
// такую ошибку, даже если MaxAttempts > 1 и WithRetryIf разрешает повтор.
// Nil возвращается как nil. Ошибка сохраняет исходную цепочку для [errors.Is]
// и [errors.As].
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	if IsPermanent(err) {
		return err
	}
	return &permanentError{err: err}
}

// IsPermanent сообщает, была ли ошибка или ошибка в её цепочке помечена
// функцией Permanent.
func IsPermanent(err error) bool {
	var target *permanentError
	return errors.As(err, &target)
}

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
	mu                   sync.Mutex
	state                lifecycleState
	config               Config
	observer             Observer
	observerPanicHandler func(context.Context, ObserverPanicInfo)
	fn                   HandlerFunc
	retryIf              func(error) bool
	enable               func(context.Context) (bool, error)

	cancel context.CancelFunc
	done   chan struct{}
	wg     sync.WaitGroup
}

// ticketState — состояние одного слота-тикета. Поля принадлежат
// единственной горутине event loop и не требуют синхронизации.
type ticketState struct {
	// running — на тикете выполняется задача.
	running bool
	// readyAt — момент, когда тикет снова будет готов; zero — готов сразу.
	readyAt time.Time
}

// completion — результат задачи с номером освободившегося тикета.
type completion struct {
	ticket int
	result TaskResult
}

// scheduler хранит состояние event loop. Поля принадлежат единственной
// горутине loop и не требуют синхронизации.
type scheduler struct {
	processor   *Processor
	tickets     []ticketState
	completions chan completion
	timer       *time.Timer // создаётся лениво при первом cooldown
}

// NewPeriodTask создаёт процессор периодических задач.
//
// Конфигурация и handler валидируются; при ошибке возвращается ошибка без
// запуска горутин и без регистрации метрик.
//
//nolint:gocritic // Config передаётся по значению в публичном API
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
		state:                stateNew,
		config:               c,
		observer:             observer,
		observerPanicHandler: o.observerPanicHandler,
		fn:                   fn,
		retryIf:              retryIf,
		enable:               o.enable,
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

	p.callObserver(ctx, "StartProcessor", func() {
		p.observer.StartProcessor(ctx, ProcessorInfo{Name: p.config.Name})
	})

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

	p.callObserver(context.WithoutCancel(ctx), "StopProcessor", func() {
		p.observer.StopProcessor(context.WithoutCancel(ctx), ProcessorInfo{Name: p.config.Name})
	})

	p.mu.Lock()
	p.state = stateStopped
	p.cancel = nil
	close(done)
	p.mu.Unlock()
}

// run — event loop процессора. Только эта горутина управляет тикетами и
// таймером.
func (p *Processor) run(ctx context.Context) {
	defer p.wg.Done()

	s := scheduler{
		processor:   p,
		tickets:     make([]ticketState, p.config.Concurrency),
		completions: make(chan completion, p.config.Concurrency),
	}
	s.loop(ctx)
}

// loop обслуживает независимые тикеты: на старте все тикеты готовы и
// запускаются одновременно; завершившаяся задача с wait=true отправляет свой
// тикет в cooldown на Interval, а с wait=false сразу возвращает его в работу.
// Если готовых тикетов нет, event loop спит до ближайшего cooldown или
// завершения задачи.
func (s *scheduler) loop(ctx context.Context) {
	interval := s.processor.config.Interval
	defer func() {
		if s.timer != nil {
			s.timer.Stop()
		}
	}()

	for {
		if ctx.Err() != nil {
			return
		}

		s.startReadyTasks(ctx)
		if ctx.Err() != nil {
			return
		}

		scheduleTick := s.scheduleTimer(s.nextReadyAt())
		select {
		case <-ctx.Done():
			return
		case <-scheduleTick:
			// Ближайший cooldown истёк — startReadyTasks на следующей итерации.
		case c := <-s.completions:
			s.complete(c, interval)
		}
	}
}

// startReadyTasks запускает задачи на готовых тикетах. WithEnable вызывается
// перед запуском каждого готового тикета; при WithEnable = false или ошибке
// этот тикет уходит в cooldown на Interval, остальные тикеты продолжают
// работать независимо.
func (s *scheduler) startReadyTasks(ctx context.Context) {
	p := s.processor
	now := time.Now()
	for i := range s.tickets {
		t := &s.tickets[i]
		if t.running || (!t.readyAt.IsZero() && t.readyAt.After(now)) {
			continue
		}
		if ctx.Err() != nil {
			return
		}

		if p.enable != nil {
			enabled, err := invokeEnable(ctx, p.enable)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				s.notifySkipped(ctx, SkipReasonEnableError, err)
				t.readyAt = time.Now().Add(p.config.Interval)
				continue
			}
			if !enabled {
				s.notifySkipped(ctx, SkipReasonDisabled, nil)
				t.readyAt = time.Now().Add(p.config.Interval)
				continue
			}
		}

		s.startTask(ctx, i)
	}
}

func (s *scheduler) startTask(ctx context.Context, idx int) {
	p := s.processor
	s.tickets[idx].running = true
	s.tickets[idx].readyAt = time.Time{}

	completions := s.completions
	p.wg.Go(func() {
		result := p.executeTask(ctx)
		select {
		case completions <- completion{ticket: idx, result: result}:
			// Результат получит event loop и освободит тикет.
		case <-ctx.Done():
			// Процессор останавливается: event loop уже не читает
			// completions, поэтому результат не отправляем.
		}
	})
}

func (s *scheduler) complete(c completion, interval time.Duration) {
	t := &s.tickets[c.ticket]
	t.running = false
	if c.result.Wait {
		t.readyAt = time.Now().Add(interval)
		return
	}
	t.readyAt = time.Time{}
}

// nextReadyAt возвращает ближайший срок cooldown среди не выполняющихся
// тикетов. Zero означает, что ждать нечего: все тикеты running.
func (s *scheduler) nextReadyAt() time.Time {
	var next time.Time
	for i := range s.tickets {
		t := &s.tickets[i]
		if t.running || t.readyAt.IsZero() {
			continue
		}
		if next.IsZero() || t.readyAt.Before(next) {
			next = t.readyAt
		}
	}
	return next
}

// scheduleTimer переводит единственный таймер на ближайший срок readyAt.
// nil-канал отключает ветку таймера в select, когда ждать нечего.
func (s *scheduler) scheduleTimer(next time.Time) <-chan time.Time {
	if next.IsZero() {
		if s.timer != nil && !s.timer.Stop() {
			select {
			case <-s.timer.C:
			default:
			}
		}
		return nil
	}

	delay := max(time.Until(next), 0)
	if s.timer == nil {
		s.timer = time.NewTimer(delay)
		return s.timer.C
	}
	if !s.timer.Stop() {
		select {
		case <-s.timer.C:
		default:
		}
	}
	s.timer.Reset(delay)
	return s.timer.C
}

func (s *scheduler) notifySkipped(ctx context.Context, reason SkipReason, err error) {
	p := s.processor
	info := SkipInfo{
		Processor: p.config.Name,
		Reason:    reason,
		Err:       err,
	}
	p.callObserver(ctx, "TaskSkipped", func() {
		p.observer.TaskSkipped(ctx, info)
	})
}

// executeTask выполняет одну задачу со всеми попытками и уведомляет Observer.
func (p *Processor) executeTask(ctx context.Context) TaskResult {
	taskCtx, finishTask := p.startTask(ctx, TaskInfo{Processor: p.config.Name})

	var result TaskResult
	defer func() {
		finishTask(result)
	}()

	if p.config.TaskTimeout > 0 {
		var cancel context.CancelFunc
		taskCtx, cancel = context.WithTimeout(taskCtx, p.config.TaskTimeout)
		defer cancel()
	}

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
		if attempt == p.config.MaxAttempts || IsPermanent(handlerErr) || !p.retryIf(handlerErr) {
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
