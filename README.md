# processor

Планировщик периодических задач на Go с контролем конкурентности, повторными попытками, отменяемой остановкой и подключаемой наблюдаемостью.

Ядро не зависит от внешних библиотек и ничего не логирует: приложение получает события жизненного цикла, задач, попыток и пропущенных тиков через интерфейс `Observer`. Готовые адаптеры Prometheus и OpenTelemetry подключаются отдельными Go-модулями.

## Установка

```bash
go get github.com/s-ilyin/processor
```

## Быстрый старт

```go
cfg := processor.DefaultConfig()
cfg.Name = "orders-sync"
cfg.Interval = 10 * time.Second

handler := func(ctx context.Context) (wait bool, err error) {
    // Бизнес-логика задачи.
    return true, nil
}

p, err := processor.NewPeriodTask(cfg, handler)
if err != nil {
    log.Fatal(err)
}

if err := p.Start(ctx); err != nil {
    log.Fatal(err)
}
defer func() {
    stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if err := p.Stop(stopCtx); err != nil {
        log.Printf("processor %s stop: %v", cfg.Name, err)
    }
}()
```

`DefaultConfig()` возвращает корректную конфигурацию по умолчанию. Значения не подставляются конструктором автоматически: некорректный `Config` или `nil` handler отклоняются с ошибкой (`ErrInvalidConfig`, `ErrNilHandler`).

## Жизненный цикл

- `Start(ctx)` запускает event loop и планирует первый запуск задачи немедленно. Повторный вызов возвращает `ErrAlreadyStarted`, запуск после остановки — `ErrStopped`.
- Отмена переданного в `Start` контекста останавливает процессор так же, как `Stop`: event loop завершается, handler'ы получают отменённый контекст, `Observer.StopProcessor` вызывается один раз после завершения всех задач.
- `Stop(ctx)` идемпотентен и безопасен при конкурентных вызовах. Он отменяет контексты выполняющихся задач и ждёт завершения event loop и всех handler'ов до дедлайна `ctx`. Если дедлайн истёк, возвращается `ErrShutdownTimeout` (обёрнутый с ошибкой контекста), при этом процессор продолжает завершаться в фоне и уведомит `Observer.StopProcessor` после остановки всех задач.
- `Stop` до `Start` является no-op. `Start(nil)` и `Stop(nil)` возвращают `ErrNilContext`.

`handler` не может быть принудительно прерван, если игнорирует `ctx`: остановка ждёт его завершения или дедлайна, переданного в `Stop`.

## Планирование и `wait`

- После завершения handler'а с `wait=true` следующий плановый запуск планируется через `Interval` (отсчёт от завершения задачи).
- При `wait=false` следующая задача запускается немедленно, если есть свободный слот конкурентности.
- `Concurrency` ограничивает число одновременно выполняющихся задач. Если плановый тик пришёл, когда все слоты заняты, тик пропускается, вызывается `Observer.TaskSkipped` с причиной `concurrency_limit`, а таймер перезапускается на `Interval`.
- Ошибка после исчерпания попыток или паника в handler'е всегда приводят к следующему плановому запуску через `Interval`, независимо от значения `wait`.

### Повторные попытки

- `MaxAttempts` — общее число попыток, включая первую.
- Перед каждой следующей попыткой выполняется экспоненциальная задержка: `RetryDelay`, `2*RetryDelay`, `4*RetryDelay`, ... с ограничением `RetryMaxDelay`.
- `RetryJitter` (доля в `[0, 1]`) случайно уменьшает задержку: итоговая задержка лежит в `[delay*(1-jitter), delay]`.
- `Timeout` ограничивает одну попытку handler'а.
- Опция `WithRetryIf(fn)` позволяет не повторять неретраибельные ошибки. По умолчанию повторяются все ошибки.
- Паника в handler'е перехватывается, возвращается как `*PanicError` со значением и stack trace, не ретраится и не роняет процессор.
- Отмена контекста во время ожидания перед повтором прерывает ожидание немедленно.

### Проверка `Enable`

Опция `WithEnable(fn)` задаёт проверку, нужно ли выполнять задачу на очередном тике:

```go
p, err := processor.NewPeriodTask(cfg, handler, processor.WithEnable(
    func(ctx context.Context) (bool, error) {
        return featureFlags.Enabled(ctx, "orders-sync")
    },
))
```

Проверка вызывается в event loop перед каждым запуском handler'а, когда есть свободный слот конкурентности, включая немедленный перезапуск после `wait=false`. При retry внутри одной задачи проверка повторно не вызывается.

- `(true, nil)` — задача запускается как обычно.
- `(false, nil)` — handler не вызывается, `Observer.TaskSkipped` получает причину `disabled`, следующий тик планируется через `Interval`.
- `(_, err)` или паника внутри проверки — handler не вызывается, `Observer.TaskSkipped` получает причину `enable_error` и ошибку в `SkipInfo.Err` (паника передаётся как `*PanicError`), следующий тик планируется через `Interval`.

Проверка должна быть быстрой и не блокировать event loop; контекст отменяется при остановке процессора. `WithEnable(nil)` игнорируется — задача выполняется всегда.

## Вспомогательные функции

| Функция | Описание |
|---------|----------|
| `OnlyErrorWait(f)` | `wait=true` только при ошибке, при успехе — `wait=false`. |
| `AlwaysWait(f)` | Всегда возвращает `wait=true`. |
| `SkipWait(f)` | Всегда возвращает `wait=false`; при постоянных ошибках возможен busy-loop. |
| `WaitOnIdle(f)` | `wait=true`, если работы не было (`processed=false`) или была ошибка; `wait=false`, если работа обработана. |

## Наблюдаемость

Ядро предоставляет интерфейс `processor.Observer` (и `NopObserver` для встраивания):

```go
type Observer interface {
    StartProcessor(ctx context.Context, info ProcessorInfo)
    StopProcessor(ctx context.Context, info ProcessorInfo)
    StartTask(ctx context.Context, info TaskInfo) (context.Context, func(TaskResult))
    StartAttempt(ctx context.Context, info AttemptInfo) (context.Context, func(error))
    TaskSkipped(ctx context.Context, info SkipInfo)
}
```

- `StartTask` и `StartAttempt` возвращают контекст (адаптер может добавить span) и функцию завершения, которая вызывается ровно один раз; повторные вызовы безопасны.
- `TaskResult` содержит `Err`, `Wait`, `Attempts`, `Panicked`; `AttemptInfo` — номер и максимум попыток.
- `SkipInfo` содержит причину пропуска: `concurrency_limit`, `disabled` или `enable_error`, а для `enable_error` — ошибку проверки в `Err`.
- `StartProcessor` вызывается после успешного `Start` до первой задачи, `StopProcessor` — ровно один раз после остановки event loop и всех задач.
- Реализация должна быть безопасна для конкурентных вызовов и не блокировать event loop.

Опция `WithObserver(observer)` подключает реализацию; `nil` заменяется на `NopObserver`.

### Prometheus

```bash
go get github.com/s-ilyin/processor/contrib/prometheus
```

```go
obs, err := prometheus.NewObserver(prometheus.DefaultRegisterer)
if err != nil {
    log.Fatal(err)
}
p, err := processor.NewPeriodTask(cfg, handler, processor.WithObserver(obs))
```

Метрики (namespace по умолчанию `processor`, настраивается `WithNamespace`):

| Метрика | Тип | Лейблы | Описание |
|---------|-----|--------|----------|
| `processor_tasks_total` | Counter | `processor`, `outcome` | Завершённые задачи: `ok`, `error`, `panic`. |
| `processor_task_duration_seconds` | Histogram | `processor` | Длительность задачи, включая ретраи и backoff. |
| `processor_task_attempts` | Histogram | `processor` | Число фактических попыток handler'а в задаче. |
| `processor_attempt_duration_seconds` | Histogram | `processor` | Длительность одной попытки handler'а. |
| `processor_retries_total` | Counter | `processor` | Число повторных попыток (попытки сверх первой). |
| `processor_tasks_in_flight` | Gauge | `processor` | Текущее число выполняющихся задач. |
| `processor_running` | Gauge | `processor` | `1`, пока процессор запущен, иначе `0`. |
| `processor_skipped_total` | Counter | `processor`, `reason` | Пропущенные плановые тики (`concurrency_limit`, `disabled`, `enable_error`). |
| `processor_last_success_timestamp_seconds` | Gauge | `processor` | Unix-время последней успешной задачи. |

Коллекторы создаются на каждый `Observer` и регистрируются в переданном реестре (или `prometheus.DefaultRegisterer` при `nil`). При ошибке регистрации ранее зарегистрированные коллекторы откатываются; паники при конфликте нет. Корзины гистограмм настраиваются `WithDurationBuckets` и `WithAttemptBuckets`.

### OpenTelemetry

```bash
go get github.com/s-ilyin/processor/contrib/otel
```

```go
obs, err := otelprocessor.NewObserver(tracer, meter)
if err != nil {
    log.Fatal(err)
}
p, err := processor.NewPeriodTask(cfg, handler, processor.WithObserver(obs))
```

Создаются span'ы `processor.task` (атрибуты `processor.name`, `processor.outcome`, `processor.attempts`, `processor.wait`) и `processor.attempt` (`processor.name`, `processor.attempt`, `processor.max_attempts`). Ошибки записываются как exception event; для паники добавляется `exception.stacktrace`. Метрики: `processor.tasks`, `processor.task.duration`, `processor.task.attempts`, `processor.attempt.duration`, `processor.retries`, `processor.tasks.in_flight`, `processor.running`, `processor.skipped`. Если `tracer` или `meter` равен `nil`, используются глобальные провайдеры.

## Тестирование и линтер

```bash
go test -race ./...
(cd contrib/prometheus && go test -race ./...)
(cd contrib/otel && go test -race ./...)

golangci-lint run ./...
(cd contrib/prometheus && golangci-lint run ./...)
(cd contrib/otel && golangci-lint run ./...)
```
