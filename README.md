# processor

Планировщик фоновых периодических задач на Go с контролем конкурентности, повторными попытками, отменяемой остановкой и подключаемой наблюдаемостью.

## Назначение

Библиотека для задач, которые нужно выполнять повторно с ограничением параллельной нагрузки: синхронизация заказов, разбор очередей и аутбоксов, периодические запросы к БД или внешним сервисам. Это не cron: расписание строится по завершению задачи, а не по календарным тикам.

Ядро не зависит от внешних библиотек и ничего не логирует: приложение получает события жизненного цикла, задач и попыток через интерфейс `Observer`. Готовые адаптеры Prometheus и OpenTelemetry подключаются отдельными модулями.

Ключевые свойства:

- `Concurrency` задаёт число независимых слотов-тикетов под задачи.
- Одновременно выполняется не больше `Concurrency` задач; лишние задачи не встают в очередь и не пропускают тики — просто ждут освобождения тикета.
- `wait=false` сразу освобождает тикет для следующей задачи, `wait=true` отправляет его в паузу `Interval`.
- Retry и backoff выполняются внутри задачи, не занимая другие тикеты.
- Остановка отменяет контексты задач и умеет ждать завершения по дедлайну.

## Как работает ядро

Ядро состоит из одного event loop и независимых тикетов; отдельного пула горутин-воркеров и семафора нет.

```text
Concurrency = N тикетов

READY     тикет свободен, можно запускать задачу
RUNNING   на тикете выполняется задача
COOLDOWN  тикет ждёт Interval до следующего запуска
```

Состояние тикета хранится в event loop:

```go
type ticketState struct {
    running bool
    readyAt time.Time // zero — готов сразу; в будущем — cooldown до этого момента
}
```

Event loop — единственный владелец среза тикетов и единственного таймера, поэтому мьютексы и семафоры не нужны.

1. **Старт.** Все `Concurrency` тикетов готовы и сразу получают задачи. HandlerFunc выполняется в отдельной горутине, а результат возвращается в event loop через канал завершений.
2. **Освобождение тикета.** После `wait=false` тикет сразу становится готовым и берёт следующую задачу. После `wait=true`, ошибки или паники тикет получает `readyAt = now + Interval` и ждёт в cooldown.
3. **Ожидание.** Event loop ставит один таймер на ближайший `readyAt`. Если готовых тикетов и cooldown нет, таймер выключен и цикл спит до завершения задачи или отмены контекста.
4. **Проверка `Enable`.** Перед запуском каждого готового тикета вызывается `WithEnable`. Если проверка вернула `false` или ошибку, только этот тикет уходит в cooldown.
5. **Повторы.** `executeTask` и `executeWithRetry` делают попытки с backoff, ограничивают попытку через `Timeout`, задачу целиком через `TaskTimeout`, останавливают повторы по `Permanent`/`WithRetryIf` и перехватывают паники. Тикет всё это время остаётся `RUNNING`.
6. **Остановка.** `Stop(ctx)` или отмена контекста `Start` завершает event loop, отменяет контексты выполняющихся handler'ов и ждёт их завершения либо дедлайна `ctx`.

Тикеты независимы: медленная задача или retry на одном тикете не задерживает остальные. `ParallelHandler` при этом решает другую задачу — запускает несколько параллельных вызовов handler'а внутри одной задачи-волны.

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

`DefaultConfig()` возвращает конфигурацию с разумными значениями по умолчанию, но `Name` в ней пустой и обязателен к заполнению. Значения не подставляются конструктором автоматически: некорректный `Config` или `nil` handler отклоняются с ошибкой (`ErrInvalidConfig`, `ErrNilHandler`).

## Жизненный цикл

- `Start(ctx)` запускает event loop и немедленно запускает задачи на всех `Concurrency` тикетах. Повторный вызов возвращает `ErrAlreadyStarted`, запуск после остановки — `ErrStopped`.
- Отмена переданного в `Start` контекста останавливает процессор так же, как `Stop`: event loop завершается, handler'ы получают отменённый контекст, `Observer.StopProcessor` вызывается один раз после завершения всех задач.
- `Stop(ctx)` идемпотентен и безопасен при конкурентных вызовах. Он отменяет контексты выполняющихся задач и ждёт завершения event loop и всех handler'ов до дедлайна `ctx`. Если дедлайн истёк, возвращается `ErrShutdownTimeout` (обёрнутый с ошибкой контекста), при этом процессор продолжает завершаться в фоне и уведомит `Observer.StopProcessor` после остановки всех задач.
- `Stop` до `Start` является no-op. `Start(nil)` и `Stop(nil)` возвращают `ErrNilContext`.

`handler` не может быть принудительно прерван, если игнорирует `ctx`: остановка ждёт его завершения или дедлайна, переданного в `Stop`.

## Планирование и `wait`

- `Concurrency` — число независимых тикетов-слотов. На старте все тикеты готовы, поэтому одновременно запускаются `Concurrency` задач.
- После завершения задачи с `wait=true` тикет уходит в cooldown на `Interval` от завершения именно этой задачи; остальные тикеты продолжают работать независимо.
- При `wait=false` тикет сразу готов и немедленно берёт следующую задачу.
- Ошибка после исчерпания попыток или паника в handler'е всегда отправляют тикет в cooldown на `Interval`, независимо от значения `wait`.
- Когда готовых тикетов нет (все выполняются или в cooldown), event loop спит до завершения ближайшей задачи или истечения ближайшего cooldown. Пропущенных тиков из-за лимита конкурентности нет: одновременно выполняется не более `Concurrency` задач.
- Тикеты не образуют барьер-волну: медленная задача или retry на одном тикете не задерживают остальные.

### Повторные попытки

- `MaxAttempts` — общее число попыток, включая первую.
- Перед каждой следующей попыткой выполняется экспоненциальная задержка: `RetryDelay`, `2*RetryDelay`, `4*RetryDelay`, ... с ограничением `RetryMaxDelay`. При `MaxAttempts > 1` `RetryDelay` должен быть `> 0`, чтобы исключить плотный цикл повторов.
- `RetryJitter` (доля в `[0, 1]`) случайно уменьшает задержку: итоговая задержка лежит в `[delay*(1-jitter), delay]`.
- `Timeout` ограничивает одну попытку handler'а.
- `TaskTimeout` ограничивает задачу целиком, включая все попытки и задержки между ними. `0` отключает общий лимит.
- Опция `WithRetryIf(fn)` позволяет не повторять неретраибельные ошибки. По умолчанию повторяются все ошибки.
- `Permanent(err)` помечает ошибку как неретраибельную: она не повторяется независимо от `MaxAttempts` и `WithRetryIf`, сохраняя цепочку для `errors.Is`/`errors.As`. Проверка — `IsPermanent(err)`.
- Паника в handler'е перехватывается, возвращается как `*PanicError` со значением и stack trace, не ретраится и не роняет процессор.
- Отмена контекста во время ожидания перед повтором прерывает ожидание немедленно.

### Проверка `Enable`

Опция `WithEnable(fn)` задаёт проверку, нужно ли запускать задачу на готовом тикете:

```go
p, err := processor.NewPeriodTask(cfg, handler, processor.WithEnable(
    func(ctx context.Context) (bool, error) {
        return featureFlags.Enabled(ctx, "orders-sync")
    },
))
```

Проверка вызывается в event loop перед запуском каждого готового тикета, включая немедленный перезапуск после `wait=false`. При retry внутри одной задачи проверка повторно не вызывается. Тикеты независимы: отказ по одному тикету переводит в cooldown только его.

- `(true, nil)` — handler запускается на этом тикете.
- `(false, nil)` — handler не вызывается, тикет уходит в cooldown на `Interval`, а `Observer.TaskSkipped` получает причину `disabled`.
- `(_, err)` или паника внутри проверки — handler не вызывается, тикет уходит в cooldown на `Interval`, а `Observer.TaskSkipped` получает причину `enable_error` и ошибку в `SkipInfo.Err` (паника передаётся как `*PanicError`).

Проверка должна быть быстрой и не блокировать event loop; контекст отменяется при остановке процессора. `WithEnable(nil)` игнорируется — задача выполняется всегда.

## Вспомогательные функции

| Функция | Описание |
|---------|----------|
| `OnlyErrorWait(f)` | `wait=true` только при ошибке, при успехе — `wait=false`. |
| `AlwaysWait(f)` | Всегда возвращает `wait=true`. |
| `SkipWait(f)` | Всегда возвращает `wait=false`; при постоянных ошибках возможен busy-loop. |
| `WaitOnIdle(f)` | `wait=true`, если работы не было (`processed=false`) или была ошибка; `wait=false`, если работа обработана. |
| `ParallelHandler(n, f)` | Запускает `n` параллельных вызовов `f` как одну задачу-волну. |

### Параллельные волны

`ParallelHandler(concurrency, handler)` превращает один запуск задачи в волну из `concurrency` параллельных вызовов `handler`:

```go
cfg := processor.DefaultConfig()
cfg.Name = "shard-sync"
cfg.Interval = 10 * time.Second
cfg.Concurrency = 1 // снаружи одна волна, параллелизм внутри handler'а
cfg.Timeout = 30 * time.Second

p, err := processor.NewPeriodTask(cfg, processor.ParallelHandler(4, handler))
```

- Внутри одного запуска задачи `handler` вызывается `concurrency` раз одновременно в отдельных горутинах, функция ждёт завершения всех вызовов.
- Если хотя бы один вызов вернул ошибку, возвращаются `wait=true` и объединённая через `errors.Join` ошибка; ядро ретраит волну целиком после backoff.
- Если ошибок нет, `wait=true` только когда все вызовы вернули `wait=true`; `wait=false` хотя бы у одного означает немедленный следующий запуск волны.
- Паника в любой горутине перехватывается и возвращается как `Permanent(*PanicError)` со stack trace — волна не ретраится и процессор не падает.
- `Observer` видит одну задачу и одну попытку на волну, а не `concurrency` задач. `Timeout` и `TaskTimeout` ограничивают всю волну.
- При `concurrency == 1` handler вызывается напрямую без дополнительной горутины. `ParallelHandler` паникует при `nil` handler или `concurrency < 1`.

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
- `SkipInfo` содержит причину пропуска проверки `Enable`: `disabled` или `enable_error`, а для `enable_error` — ошибку проверки в `Err`.
- `StartProcessor` вызывается после успешного `Start` до первой задачи, `StopProcessor` — ровно один раз после остановки event loop и всех задач.
- Реализация должна быть безопасна для конкурентных вызовов и не блокировать event loop.
- Паника в любом методе `Observer` или в возвращённой им функции завершения перехватывается и не останавливает процессор. Для её обработки можно передать `WithObserverPanicHandler(func(ctx context.Context, info processor.ObserverPanicInfo))`: `info.Method` содержит имя метода, `info.Panic` — `*PanicError` со значением и stack trace. Паника внутри самого обработчика также перехватывается.

Опция `WithObserver(observer)` подключает реализацию; `nil` заменяется на `NopObserver`. `WithObserverPanicHandler(nil)` игнорируется.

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

Создаются span'ы `processor.task` (атрибуты `processor.name`, `processor.outcome`, `processor.attempts`, `processor.wait`) и `processor.attempt` (`processor.name`, `processor.attempt`, `processor.max_attempts`). Ошибки записываются как exception event; для паники добавляется `exception.stacktrace`. Метрики: `processor.tasks`, `processor.task.duration`, `processor.task.attempts`, `processor.attempt.duration`, `processor.retries`, `processor.tasks.in_flight`, `processor.running`. Если `tracer` или `meter` равен `nil`, используются глобальные провайдеры.

## Тестирование и линтер

```bash
go test -race ./...
(cd contrib/prometheus && go test -race ./...)
(cd contrib/otel && go test -race ./...)

golangci-lint run ./...
(cd contrib/prometheus && golangci-lint run ./...)
(cd contrib/otel && golangci-lint run ./...)
```
