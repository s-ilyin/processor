package processor

import (
	"context"
	"errors"
	"runtime/debug"
	"sync"
)

// ParallelHandler превращает handler в волну из concurrency параллельных
// выполнений: при каждом запуске задачи f вызывается concurrency раз
// одновременно в отдельных горутинах, а результат возвращается после
// завершения всех вызовов.
//
// Агрегация результатов:
//   - если хотя бы один вызов вернул ошибку, возвращается wait = true и
//     ошибка, объединённая через [errors.Join];
//   - иначе wait = true только если все вызовы вернули wait = true;
//     wait = false хотя бы у одного вызова означает немедленный следующий
//     запуск волны;
//   - паника в любой горутине перехватывается, возвращается как
//     Permanent(*PanicError) со stack trace и не роняет процессор; волна
//     при этом не ретраится.
//
// Контекст передаётся всем вызовам один раз; отмена контекста должна
// обрабатываться внутри f. Функция ждёт завершения всех горутин волны.
// При ошибке ядро ретраит всю волну целиком, повторно выполняя и успешные
// вызовы; для независимых ретраев используйте отдельные процессоры.
//
// Observer видит одну задачу и одну попытку на волну, а не concurrency задач.
// Timeout и TaskTimeout процессора ограничивают всю волну.
//
// При concurrency == 1 f вызывается напрямую без дополнительной горутины.
// ParallelHandler паникует, если f == nil или concurrency < 1.
func ParallelHandler(concurrency int, f HandlerFunc) HandlerFunc {
	if f == nil {
		panic("processor: ParallelHandler: nil handler")
	}
	if concurrency < 1 {
		panic("processor: ParallelHandler: concurrency must be >= 1")
	}

	return func(ctx context.Context) (bool, error) {
		if concurrency == 1 {
			return f(ctx)
		}

		var (
			wg    sync.WaitGroup
			waits = make([]bool, concurrency)
			errs  = make([]error, concurrency)
		)

		for i := range concurrency {
			wg.Go(func() {
				defer func() {
					if r := recover(); r != nil {
						errs[i] = Permanent(&PanicError{
							Value: r,
							Stack: debug.Stack(),
						})
					}
				}()
				waits[i], errs[i] = f(ctx)
			})
		}
		wg.Wait()

		wait := true
		for i := range concurrency {
			if errs[i] != nil {
				return true, errors.Join(errs...)
			}
			if !waits[i] {
				wait = false
			}
		}
		return wait, nil
	}
}
