package processor

import (
	"context"
	"fmt"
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
	// SkipReasonConcurrencyLimit — все слоты Concurrency заняты.
	SkipReasonConcurrencyLimit SkipReason = "concurrency_limit"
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

func (p *Processor) startTask(ctx context.Context, info TaskInfo) (context.Context, func(TaskResult)) {
	if p.observer == nil {
		return ctx, func(TaskResult) {}
	}
	observedCtx, finish := p.observer.StartTask(ctx, info)
	if observedCtx == nil {
		observedCtx = ctx
	}
	if finish == nil {
		return observedCtx, func(TaskResult) {}
	}
	return observedCtx, finish
}

func (p *Processor) startAttempt(ctx context.Context, info AttemptInfo) (context.Context, func(error)) {
	if p.observer == nil {
		return ctx, func(error) {}
	}
	observedCtx, finish := p.observer.StartAttempt(ctx, info)
	if observedCtx == nil {
		observedCtx = ctx
	}
	if finish == nil {
		return observedCtx, func(error) {}
	}
	return observedCtx, finish
}
