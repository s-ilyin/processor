package processor

import "context"

// OnlyErrorWait преобразует хендлер, возвращающий только error, в формат
// планировщика.
//
// Поведение wait:
//   - f вернула ошибку → wait = true (ждём Interval перед следующей попыткой);
//   - f завершилась успешно → wait = false (следующая задача сразу).
//
// Подходит для обработчиков, которые выполняют одну итерацию работы и сразу
// готовы перейти к следующей: при успехе цикл продолжается без паузы, а при
// ошибке делается пауза Interval. Для пустой очереди используйте WaitOnIdle,
// иначе обработчик будет крутиться вхолостую без паузы.
//
// После исчерпания MaxAttempts или паники ядро всё равно планирует следующую
// задачу через Interval независимо от возвращённого wait.
//
// OnlyErrorWait паникует, если f == nil.
func OnlyErrorWait(f func(ctx context.Context) error) func(ctx context.Context) (bool, error) {
	if f == nil {
		panic("processor: OnlyErrorWait: nil handler")
	}
	return func(ctx context.Context) (bool, error) {
		err := f(ctx)
		if err != nil {
			return true, err
		}

		return false, nil
	}
}

// AlwaysWait преобразует хендлер, возвращающий только error, в формат
// планировщика, всегда устанавливая wait = true.
//
// Поведение wait:
//   - любое завершение f (успех или ошибка) → wait = true
//     (следующая попытка через Interval после завершения задачи).
//
// Подходит для регулярных задач по расписанию, где важно выдержать паузу
// Interval между итерациями. Учитывайте, что Interval отсчитывается от
// завершения handler'а, поэтому фактический период равен длительности задачи
// плюс Interval.
//
// AlwaysWait паникует, если f == nil.
func AlwaysWait(f func(ctx context.Context) error) func(ctx context.Context) (bool, error) {
	if f == nil {
		panic("processor: AlwaysWait: nil handler")
	}
	return func(ctx context.Context) (bool, error) {
		return true, f(ctx)
	}
}

// SkipWait преобразует хендлер, возвращающий только error, в формат
// планировщика, всегда устанавливая wait = false.
//
// Поведение wait:
//   - любое завершение f (успех или ошибка) → wait = false
//     (следующая задача запускается сразу после завершения текущей).
//
// Подходит для непрерывных воркеров без пауз (например, «читаем из
// канала и обрабатываем»). Осторожно: при успешном handler'е, который
// завершается мгновенно, получится busy-loop — для пустой очереди
// используйте WaitOnIdle. После исчерпания MaxAttempts или паники ядро
// всё равно планирует следующую задачу через Interval; при MaxAttempts > 1
// повторы выполняются с задержкой RetryDelay/RetryMaxDelay.
//
// SkipWait паникует, если f == nil.
func SkipWait(f func(ctx context.Context) error) func(ctx context.Context) (bool, error) {
	if f == nil {
		panic("processor: SkipWait: nil handler")
	}
	return func(ctx context.Context) (bool, error) {
		return false, f(ctx)
	}
}

// WaitOnIdle оборачивает хендлер, который сам сообщает, была ли
// обработана работа (processed bool).
//
// Поведение wait:
//   - f вернула ошибку                 → wait = true (ждём Interval);
//   - f вернула processed = false, nil → wait = true (ждём Interval);
//   - f вернула processed = true, nil  → wait = false (сразу берём следующую).
//
// Ошибка имеет приоритет над processed: если f вернула (true, err),
// wait всё равно будет true, потому что при ошибке нужно подождать перед
// следующей попыткой.
//
// Подходит для воркеров очередей: пустая очередь не крутит цикл вхолостую,
// а непустая обрабатывается без задержек.
//
// WaitOnIdle паникует, если f == nil.
func WaitOnIdle(f func(ctx context.Context) (processed bool, err error)) func(ctx context.Context) (bool, error) {
	if f == nil {
		panic("processor: WaitOnIdle: nil handler")
	}
	return func(ctx context.Context) (bool, error) {
		processed, err := f(ctx)
		if err != nil {
			return true, err
		}
		return !processed, nil
	}
}
