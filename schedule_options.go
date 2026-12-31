package processor

import "context"

// Option — функциональная опция для NewPeriodTask.
type Option func(*options)

type options struct {
	observer             Observer
	observerPanicHandler func(context.Context, ObserverPanicInfo)
	retryIf              func(error) bool
	enable               func(context.Context) (bool, error)
}

func defaultOptions() options {
	return options{}
}

// WithObserver подключает хук наблюдаемости процессора. Если observer == nil,
// используется NopObserver.
func WithObserver(observer Observer) Option {
	return func(o *options) {
		o.observer = observer
	}
}

// WithObserverPanicHandler задаёт обработчик паник в методах Observer и в
// возвращённых Observer функциях завершения. Вызывается синхронно в горутине
// процессора; паника внутри самого обработчика перехватывается. Если
// обработчик не задан, паники Observer игнорируются, а процессор продолжает
// работу. Nil-функция игнорируется.
func WithObserverPanicHandler(fn func(ctx context.Context, info ObserverPanicInfo)) Option {
	return func(o *options) {
		if fn != nil {
			o.observerPanicHandler = fn
		}
	}
}

// WithRetryIf задаёт предикат, решающий, стоит ли повторять попытку после
// ошибки. По умолчанию повторяются все ошибки, пока не исчерпан MaxAttempts.
// Ошибки, помеченные Permanent, не повторяются независимо от предиката.
// Nil-предикат игнорируется.
func WithRetryIf(fn func(error) bool) Option {
	return func(o *options) {
		if fn != nil {
			o.retryIf = fn
		}
	}
}

// WithEnable задаёт проверку, нужно ли запускать задачу на готовом тикете.
// Проверка вызывается в event loop перед запуском каждого готового тикета, в
// том числе перед немедленным перезапуском после wait=false. Внутри одной
// задачи при повторах (retry) проверка не вызывается.
//
// Семантика:
//   - enabled == true, err == nil — handler запускается на этом тикете;
//   - enabled == false, err == nil — handler не вызывается, тикет уходит в
//     cooldown на Interval, а Observer.TaskSkipped получает причину
//     SkipReasonDisabled;
//   - err != nil — handler не вызывается, тикет уходит в cooldown на Interval,
//     а Observer.TaskSkipped получает причину SkipReasonEnableError и ошибку в
//     SkipInfo.Err;
//   - паника внутри проверки перехватывается и передаётся как *PanicError с
//     причиной SkipReasonEnableError.
//
// Проверка должна быть быстрой и не блокировать event loop; контекст
// отменяется при остановке процессора. Nil-функция игнорируется (задача
// выполняется всегда).
func WithEnable(fn func(ctx context.Context) (bool, error)) Option {
	return func(o *options) {
		if fn != nil {
			o.enable = fn
		}
	}
}
