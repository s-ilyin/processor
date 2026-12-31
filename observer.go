package processor

import (
	"context"
	"fmt"
	"runtime/debug"
)

// ProcessorInfo описывает событие жизненного цикла процессора.
//
//nolint:revive // ProcessorInfo — часть публичного API
type ProcessorInfo struct {
	Name string
}

// TaskInfo описывает запуск задачи.
type TaskInfo struct {
	Processor string
}

// AttemptInfo описывает одну попытку выполнения handler.
type AttemptInfo struct {
	Processor   string
	Attempt     int // номер попытки, начиная с 1
	MaxAttempts int
}

// SkipReason объясняет, почему плановый запуск был пропущен.
type SkipReason string

const (
	// SkipReasonDisabled — проверка WithEnable вернула false.
	SkipReasonDisabled SkipReason = "disabled"
	// SkipReasonEnableError — проверка WithEnable вернула ошибку или панику.
	SkipReasonEnableError SkipReason = "enable_error"
)

// SkipInfo описывает пропущенный плановый запуск.
type SkipInfo struct {
	Processor string
	Reason    SkipReason
	// Err — ошибка проверки WithEnable для причины SkipReasonEnableError;
	// для остальных причин nil.
	Err error
}

// TaskResult — итог выполнения задачи (включая все попытки).
type TaskResult struct {
	// Err — последняя ошибка попытки, ошибка паники или ошибка отмены
	// контекста; nil при успехе.
	Err error
	// Wait — нужно ли планировать следующую задачу через Interval.
	Wait bool
	// Attempts — фактическое число выполненных попыток handler.
	Attempts int
	// Panicked — true, если handler завершился паникой.
	Panicked bool
}

// ObserverPanicInfo описывает панику в методе Observer.
type ObserverPanicInfo struct {
	// Processor — имя процессора.
	Processor string
	// Method — имя метода Observer: StartProcessor, StopProcessor,
	// StartTask, FinishTask, StartAttempt, FinishAttempt или TaskSkipped.
	Method string
	// Panic — перехваченная паника со stack trace.
	Panic *PanicError
}

// PanicError содержит значение паники и стек горутины handler.
type PanicError struct {
	Value any
	Stack []byte
}

// Error возвращает текстовое описание паники.
func (e *PanicError) Error() string {
	if e == nil {
		return "panic: <nil>"
	}
	return fmt.Sprintf("panic: %v", e.Value)
}

// Unwrap возвращает значение паники, если оно реализует error.
func (e *PanicError) Unwrap() error {
	if e == nil {
		return nil
	}
	err, _ := e.Value.(error)
	return err
}

// Observer — хук наблюдаемости процессора.
//
// Реализация должна быть безопасна для одновременного вызова из нескольких
// горутин и не должна блокировать event loop. StartTask и StartAttempt
// возвращают контекст для дочерних операций (например, со span) и функцию
// завершения, которая вызывается ровно один раз. Nil-контекст или nil-функция
// завершения от Observer заменяются безопасными значениями.
//
// StartProcessor вызывается при успешном старте до запуска первой задачи.
// StopProcessor вызывается один раз после завершения event loop и всех задач
// (в том числе при отмене контекста Start без явного вызова Stop).
//
// Паника в любом методе Observer или в возвращённой им функции завершения
// перехватывается, не останавливает процессор и передаётся в обработчик
// WithObserverPanicHandler (если он задан). Блокировка внутри Observer
// по-прежнему задерживает event loop и должна быть исключена реализацией.
type Observer interface {
	StartProcessor(ctx context.Context, info ProcessorInfo)
	StopProcessor(ctx context.Context, info ProcessorInfo)
	StartTask(ctx context.Context, info TaskInfo) (context.Context, func(TaskResult))
	StartAttempt(ctx context.Context, info AttemptInfo) (context.Context, func(error))
	TaskSkipped(ctx context.Context, info SkipInfo)
}

// NopObserver — Observer без побочных эффектов. Его можно встраивать в
// собственные реализации, чтобы не реализовывать все методы вручную.
type NopObserver struct{}

var _ Observer = NopObserver{}

// StartProcessor реализует Observer.
func (NopObserver) StartProcessor(context.Context, ProcessorInfo) {}

// StopProcessor реализует Observer.
func (NopObserver) StopProcessor(context.Context, ProcessorInfo) {}

// StartTask реализует Observer.
func (NopObserver) StartTask(ctx context.Context, _ TaskInfo) (context.Context, func(TaskResult)) {
	return ctx, func(TaskResult) {}
}

// StartAttempt реализует Observer.
func (NopObserver) StartAttempt(ctx context.Context, _ AttemptInfo) (context.Context, func(error)) {
	return ctx, func(error) {}
}

// TaskSkipped реализует Observer.
func (NopObserver) TaskSkipped(context.Context, SkipInfo) {}

func (p *Processor) callObserver(ctx context.Context, method string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			p.reportObserverPanic(ctx, method, &PanicError{Value: r, Stack: debug.Stack()})
		}
	}()
	fn()
}

func (p *Processor) reportObserverPanic(ctx context.Context, method string, panicErr *PanicError) {
	if p.observerPanicHandler == nil {
		return
	}
	info := ObserverPanicInfo{
		Processor: p.config.Name,
		Method:    method,
		Panic:     panicErr,
	}
	defer func() {
		// Паника в самом обработчике не должна ронять процессор.
		_ = recover()
	}()
	p.observerPanicHandler(ctx, info)
}

func (p *Processor) startTask(ctx context.Context, info TaskInfo) (context.Context, func(TaskResult)) {
	if p.observer == nil {
		return ctx, func(TaskResult) {}
	}
	observedCtx, finish, panicErr := p.safeStartTask(ctx, info)
	if panicErr != nil {
		p.reportObserverPanic(ctx, "StartTask", panicErr)
		return ctx, func(TaskResult) {}
	}
	if observedCtx == nil {
		observedCtx = ctx
	}
	if finish == nil {
		return observedCtx, func(TaskResult) {}
	}
	return observedCtx, func(result TaskResult) {
		p.callObserver(ctx, "FinishTask", func() {
			finish(result)
		})
	}
}

func (p *Processor) safeStartTask(ctx context.Context, info TaskInfo) (
	observedCtx context.Context,
	finish func(TaskResult),
	panicErr *PanicError,
) {
	defer func() {
		if r := recover(); r != nil {
			panicErr = &PanicError{Value: r, Stack: debug.Stack()}
		}
	}()
	observedCtx, finish = p.observer.StartTask(ctx, info)
	return observedCtx, finish, nil
}

func (p *Processor) startAttempt(ctx context.Context, info AttemptInfo) (context.Context, func(error)) {
	if p.observer == nil {
		return ctx, func(error) {}
	}
	observedCtx, finish, panicErr := p.safeStartAttempt(ctx, info)
	if panicErr != nil {
		p.reportObserverPanic(ctx, "StartAttempt", panicErr)
		return ctx, func(error) {}
	}
	if observedCtx == nil {
		observedCtx = ctx
	}
	if finish == nil {
		return observedCtx, func(error) {}
	}
	return observedCtx, func(err error) {
		p.callObserver(ctx, "FinishAttempt", func() {
			finish(err)
		})
	}
}

func (p *Processor) safeStartAttempt(ctx context.Context, info AttemptInfo) (
	observedCtx context.Context,
	finish func(error),
	panicErr *PanicError,
) {
	defer func() {
		if r := recover(); r != nil {
			panicErr = &PanicError{Value: r, Stack: debug.Stack()}
		}
	}()
	observedCtx, finish = p.observer.StartAttempt(ctx, info)
	return observedCtx, finish, nil
}
