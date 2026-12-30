package processor

import "context"

// Option — функциональная опция для NewPeriodTask.
type Option func(*options)

type options struct {
	observer Observer
	retryIf  func(error) bool
	enable   func(context.Context) (bool, error)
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

// WithRetryIf задаёт предикат, решающий, стоит ли повторять попытку после
// ошибки. По умолчанию повторяются все ошибки, пока не исчерпан MaxAttempts.
// Nil-предикат игнорируется.
func WithRetryIf(fn func(error) bool) Option {
	return func(o *options) {
		if fn != nil {
			o.retryIf = fn
		}
	}
}

// WithEnable задаёт проверку, нужно ли выполнять задачу на очередном тике.
// Проверка вызывается в event loop перед каждым запуском handler'а, когда
// есть свободный слот конкурентности, в том числе перед немедленным
// перезапуском после wait=false. Внутри одной задачи при повторах (retry)
// проверка не вызывается.
//
// Семантика:
//   - enabled == true, err == nil — handler запускается как обычно;
//   - enabled == false, err == nil — handler не вызывается,
//     Observer.TaskSkipped получает причину SkipReasonDisabled, следующий тик
//     планируется через Interval;
//   - err != nil — handler не вызывается, Observer.TaskSkipped получает причину
//     SkipReasonEnableError и ошибку в SkipInfo.Err, следующий тик планируется
//     через Interval;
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
