package otelprocessor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/s-ilyin/processor"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Observer реализует processor.Observer и записывает OTel span'ы и метрики.
//
// Span'ы:
//   - "processor.task" с атрибутами processor.name, processor.outcome,
//     processor.attempts, processor.wait;
//   - "processor.attempt" с атрибутами processor.name, processor.attempt,
//     processor.max_attempts.
//
// Метрики:
//   - processor.tasks{processor.name, processor.outcome};
//   - processor.task.duration{processor.name} (histogram, unit s);
//   - processor.task.attempts{processor.name} (histogram, unit {attempt});
//   - processor.attempt.duration{processor.name} (histogram, unit s);
//   - processor.retries{processor.name};
//   - processor.tasks.in_flight{processor.name} (up/down counter);
//   - processor.running{processor.name} (up/down counter);
//   - processor.skipped{processor.name, processor.skip_reason}.
type Observer struct {
	tracer          trace.Tracer
	tasks           metric.Int64Counter
	taskDuration    metric.Float64Histogram
	taskAttempts    metric.Int64Histogram
	attemptDuration metric.Float64Histogram
	retries         metric.Int64Counter
	tasksInFlight   metric.Int64UpDownCounter
	running         metric.Int64UpDownCounter
	skipped         metric.Int64Counter
	spanKind        trace.SpanKind
}

var _ processor.Observer = (*Observer)(nil)

// NewObserver создаёт Observer поверх tracer и meter. Если tracer == nil,
// используется tracer из глобального TracerProvider; если meter == nil —
// meter из глобального MeterProvider.
func NewObserver(tracer trace.Tracer, meter metric.Meter, opts ...Option) (*Observer, error) {
	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if tracer == nil {
		tracer = otel.GetTracerProvider().Tracer(cfg.instrumentationName)
	}
	if meter == nil {
		meter = otel.GetMeterProvider().Meter(cfg.instrumentationName)
	}

	tasks, err := meter.Int64Counter(
		"processor.tasks",
		metric.WithDescription("Total number of completed processor tasks by outcome."),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.tasks counter: %w", err)
	}
	taskDuration, err := meter.Float64Histogram(
		"processor.task.duration",
		metric.WithDescription("Duration of processor tasks, including retries."),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.task.duration histogram: %w", err)
	}
	taskAttempts, err := meter.Int64Histogram(
		"processor.task.attempts",
		metric.WithDescription("Number of handler attempts performed per processor task."),
		metric.WithUnit("{attempt}"),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.task.attempts histogram: %w", err)
	}
	attemptDuration, err := meter.Float64Histogram(
		"processor.attempt.duration",
		metric.WithDescription("Duration of a single processor handler attempt."),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.attempt.duration histogram: %w", err)
	}
	retries, err := meter.Int64Counter(
		"processor.retries",
		metric.WithDescription("Total number of processor task retries."),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.retries counter: %w", err)
	}
	tasksInFlight, err := meter.Int64UpDownCounter(
		"processor.tasks.in_flight",
		metric.WithDescription("Number of processor tasks currently in flight."),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.tasks.in_flight counter: %w", err)
	}
	running, err := meter.Int64UpDownCounter(
		"processor.running",
		metric.WithDescription("Number of running processor instances."),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.running counter: %w", err)
	}
	skipped, err := meter.Int64Counter(
		"processor.skipped",
		metric.WithDescription("Total number of skipped processor schedule ticks by reason."),
	)
	if err != nil {
		return nil, fmt.Errorf("create processor.skipped counter: %w", err)
	}

	return &Observer{
		tracer:          tracer,
		tasks:           tasks,
		taskDuration:    taskDuration,
		taskAttempts:    taskAttempts,
		attemptDuration: attemptDuration,
		retries:         retries,
		tasksInFlight:   tasksInFlight,
		running:         running,
		skipped:         skipped,
		spanKind:        cfg.spanKind,
	}, nil
}

// StartProcessor реализует processor.Observer.
func (o *Observer) StartProcessor(ctx context.Context, info processor.ProcessorInfo) {
	ctx = nonNilContext(ctx)
	o.running.Add(ctx, 1, metric.WithAttributes(attribute.String("processor.name", info.Name)))
}

// StopProcessor реализует processor.Observer.
func (o *Observer) StopProcessor(ctx context.Context, info processor.ProcessorInfo) {
	ctx = nonNilContext(ctx)
	o.running.Add(ctx, -1, metric.WithAttributes(attribute.String("processor.name", info.Name)))
}

// StartTask реализует processor.Observer.
func (o *Observer) StartTask(ctx context.Context, info processor.TaskInfo) (context.Context, func(processor.TaskResult)) {
	ctx = nonNilContext(ctx)

	attrs := []attribute.KeyValue{attribute.String("processor.name", info.Processor)}
	ctx, span := o.tracer.Start( //nolint:spancheck // span завершается в возвращаемом finish
		ctx,
		"processor.task",
		trace.WithSpanKind(o.spanKind),
		trace.WithAttributes(attrs...),
	)

	startedAt := time.Now()
	metricAttrs := metric.WithAttributes(attrs...)
	o.tasksInFlight.Add(ctx, 1, metricAttrs)

	var once sync.Once
	return ctx, func(result processor.TaskResult) { //nolint:spancheck // span завершается в возвращаемом finish
		once.Do(func() {
			o.tasksInFlight.Add(ctx, -1, metricAttrs)
			o.taskDuration.Record(ctx, time.Since(startedAt).Seconds(), metricAttrs)
			if result.Attempts > 0 {
				o.taskAttempts.Record(ctx, int64(result.Attempts), metricAttrs)
			}
			if result.Attempts > 1 {
				o.retries.Add(ctx, int64(result.Attempts-1), metricAttrs)
			}

			outcome := taskOutcome(result)
			outcomeAttrs := append(append([]attribute.KeyValue(nil), attrs...),
				attribute.String("processor.outcome", outcome))
			o.tasks.Add(ctx, 1, metric.WithAttributes(outcomeAttrs...))

			span.SetAttributes(
				attribute.String("processor.outcome", outcome),
				attribute.Int("processor.attempts", result.Attempts),
				attribute.Bool("processor.wait", result.Wait),
			)
			if result.Err != nil {
				recordError(span, result.Err)
				span.SetStatus(codes.Error, outcome)
			}
			span.End()
		})
	}
}

// StartAttempt реализует processor.Observer.
func (o *Observer) StartAttempt(ctx context.Context, info processor.AttemptInfo) (context.Context, func(error)) {
	ctx = nonNilContext(ctx)

	attrs := []attribute.KeyValue{
		attribute.String("processor.name", info.Processor),
		attribute.Int("processor.attempt", info.Attempt),
		attribute.Int("processor.max_attempts", info.MaxAttempts),
	}
	ctx, span := o.tracer.Start( //nolint:spancheck // span завершается в возвращаемом finish
		ctx,
		"processor.attempt",
		trace.WithSpanKind(o.spanKind),
		trace.WithAttributes(attrs...),
	)

	startedAt := time.Now()
	metricAttrs := metric.WithAttributes(attribute.String("processor.name", info.Processor))

	var once sync.Once
	return ctx, func(err error) { //nolint:spancheck // span завершается в возвращаемом finish
		once.Do(func() {
			o.attemptDuration.Record(ctx, time.Since(startedAt).Seconds(), metricAttrs)
			if err != nil {
				recordError(span, err)
				span.SetStatus(codes.Error, "error")
			}
			span.End()
		})
	}
}

// TaskSkipped реализует processor.Observer.
func (o *Observer) TaskSkipped(ctx context.Context, info processor.SkipInfo) {
	ctx = nonNilContext(ctx)
	o.skipped.Add(ctx, 1, metric.WithAttributes(
		attribute.String("processor.name", info.Processor),
		attribute.String("processor.skip_reason", string(info.Reason)),
	))
}

func taskOutcome(result processor.TaskResult) string {
	switch {
	case result.Panicked:
		return "panic"
	case result.Err != nil:
		return "error"
	default:
		return "ok"
	}
}

func nonNilContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func recordError(span trace.Span, err error) {
	var panicErr *processor.PanicError
	if errors.As(err, &panicErr) && len(panicErr.Stack) > 0 {
		span.RecordError(err, trace.WithAttributes(
			attribute.String("exception.stacktrace", string(panicErr.Stack)),
		))
		return
	}
	span.RecordError(err)
}
