package otelprocessor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/s-ilyin/processor"
	otelprocessor "github.com/s-ilyin/processor/contrib/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type testTelemetry struct {
	reader *sdkmetric.ManualReader
	spans  *tracetest.SpanRecorder
	meter  metric.Meter
	tracer trace.Tracer
}

func newTestTelemetry(t *testing.T) *testTelemetry {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(context.Background())
	})

	spans := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	t.Cleanup(func() {
		_ = tracerProvider.Shutdown(context.Background())
	})

	return &testTelemetry{
		reader: reader,
		spans:  spans,
		meter:  meterProvider.Meter("test"),
		tracer: tracerProvider.Tracer("test"),
	}
}

func (tt *testTelemetry) collect(t *testing.T) map[string]metricdata.Metrics {
	t.Helper()

	var rm metricdata.ResourceMetrics
	if err := tt.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	out := make(map[string]metricdata.Metrics)
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			out[metric.Name] = metric
		}
	}
	return out
}

func TestObserverLifecycleAndTask(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	obs, err := otelprocessor.NewObserver(tt.tracer, tt.meter)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	obs.StartProcessor(context.Background(), processor.ProcessorInfo{Name: "p"})
	if got := sumValue(t, tt.collect(t), "processor.running", map[string]any{"processor.name": "p"}); got != 1 {
		t.Fatalf("running after start = %v, want 1", got)
	}

	ctx, finishTask := obs.StartTask(context.Background(), processor.TaskInfo{Processor: "p"})
	if ctx == nil {
		t.Fatal("StartTask returned nil context")
	}
	if got := sumValue(t, tt.collect(t), "processor.tasks.in_flight", map[string]any{"processor.name": "p"}); got != 1 {
		t.Fatalf("in_flight before finish = %v, want 1", got)
	}

	attemptCtx, finishAttempt := obs.StartAttempt(ctx, processor.AttemptInfo{
		Processor:   "p",
		Attempt:     1,
		MaxAttempts: 3,
	})
	if attemptCtx == nil {
		t.Fatal("StartAttempt returned nil context")
	}
	finishAttempt(errors.New("boom"))
	finishAttempt(nil) // повторный вызов не должен задваивать метрики

	finishTask(processor.TaskResult{Attempts: 2, Wait: true, Err: errors.New("boom")})
	finishTask(processor.TaskResult{Attempts: 1}) // повторный вызов безопасен

	metrics := tt.collect(t)
	if got := sumValue(t, metrics, "processor.tasks.in_flight", map[string]any{"processor.name": "p"}); got != 0 {
		t.Fatalf("in_flight after finish = %v, want 0", got)
	}
	if got := sumValue(t, metrics, "processor.tasks", map[string]any{
		"processor.name":    "p",
		"processor.outcome": "error",
	}); got != 1 {
		t.Fatalf("tasks error = %v, want 1", got)
	}
	if got := sumValue(t, metrics, "processor.retries", map[string]any{"processor.name": "p"}); got != 1 {
		t.Fatalf("retries = %v, want 1", got)
	}
	if got := histogramCount(t, metrics, "processor.task.duration", map[string]any{"processor.name": "p"}); got != 1 {
		t.Fatalf("task duration count = %d, want 1", got)
	}
	if got := histogramCount(t, metrics, "processor.attempt.duration", map[string]any{"processor.name": "p"}); got != 1 {
		t.Fatalf("attempt duration count = %d, want 1", got)
	}
	if got := histogramCount(t, metrics, "processor.task.attempts", map[string]any{"processor.name": "p"}); got != 1 {
		t.Fatalf("task attempts count = %d, want 1", got)
	}

	ended := tt.spans.Ended()
	if len(ended) != 2 {
		t.Fatalf("ended spans = %d, want 2", len(ended))
	}
	attemptSpan := findSpan(t, ended, "processor.attempt")
	if attemptSpan.Status().Code != codes.Error {
		t.Fatalf("attempt span status = %v, want Error", attemptSpan.Status().Code)
	}
	taskSpan := findSpan(t, ended, "processor.task")
	if taskSpan.Status().Code != codes.Error {
		t.Fatalf("task span status = %v, want Error", taskSpan.Status().Code)
	}
	assertSpanAttrs(t, taskSpan.Attributes(), map[string]string{
		"processor.name":     "p",
		"processor.outcome":  "error",
		"processor.attempts": "2",
		"processor.wait":     "true",
	})

	obs.TaskSkipped(context.Background(), processor.SkipInfo{
		Processor: "p",
		Reason:    processor.SkipReasonConcurrencyLimit,
	})
	metrics = tt.collect(t)
	if got := sumValue(t, metrics, "processor.skipped", map[string]any{
		"processor.name":        "p",
		"processor.skip_reason": "concurrency_limit",
	}); got != 1 {
		t.Fatalf("skipped = %v, want 1", got)
	}

	obs.StopProcessor(context.Background(), processor.ProcessorInfo{Name: "p"})
	if got := sumValue(t, tt.collect(t), "processor.running", map[string]any{"processor.name": "p"}); got != 0 {
		t.Fatalf("running after stop = %v, want 0", got)
	}
}

func TestObserverPanicAndNilContext(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	obs, err := otelprocessor.NewObserver(tt.tracer, tt.meter, otelprocessor.WithSpanKind(trace.SpanKindServer))
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	ctx, finish := obs.StartTask(context.Background(), processor.TaskInfo{Processor: "panic"})
	if ctx == nil {
		t.Fatal("StartTask returned nil context")
	}
	finish(processor.TaskResult{
		Err:      &processor.PanicError{Value: "boom", Stack: []byte("stack trace")},
		Panicked: true,
		Attempts: 1,
	})

	metrics := tt.collect(t)
	if got := sumValue(t, metrics, "processor.tasks", map[string]any{
		"processor.name":    "panic",
		"processor.outcome": "panic",
	}); got != 1 {
		t.Fatalf("panic tasks = %v, want 1", got)
	}

	ended := tt.spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	span := ended[0]
	if span.SpanKind() != trace.SpanKindServer {
		t.Fatalf("span kind = %v, want server", span.SpanKind())
	}
	if span.Status().Code != codes.Error {
		t.Fatalf("span status = %v, want Error", span.Status().Code)
	}
	events := span.Events()
	if len(events) == 0 || events[0].Name != "exception" {
		t.Fatalf("span events = %v, want exception event", events)
	}
	hasStack := false
	for _, attr := range events[0].Attributes {
		if attr.Key == "exception.stacktrace" && attr.Value.AsString() == "stack trace" {
			hasStack = true
		}
	}
	if !hasStack {
		t.Fatal("exception.stacktrace attribute not found")
	}

	// nil-контекст в методах жизненного цикла и попыток не должен паниковать.
	var nilCtx context.Context
	obs.StartProcessor(nilCtx, processor.ProcessorInfo{Name: "panic"})
	obs.StopProcessor(nilCtx, processor.ProcessorInfo{Name: "panic"})
	obs.TaskSkipped(nilCtx, processor.SkipInfo{Processor: "panic", Reason: processor.SkipReasonConcurrencyLimit})
	_, finishAttempt := obs.StartAttempt(nilCtx, processor.AttemptInfo{
		Processor:   "panic",
		Attempt:     1,
		MaxAttempts: 1,
	})
	finishAttempt(nil)
}

func TestObserverWithProcessor(t *testing.T) {
	t.Parallel()

	tt := newTestTelemetry(t)
	obs, err := otelprocessor.NewObserver(tt.tracer, tt.meter)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	cfg := processor.DefaultConfig()
	cfg.Name = "integration"
	cfg.Interval = time.Hour
	cfg.RetryJitter = 0

	done := make(chan struct{})
	p, err := processor.NewPeriodTask(cfg, func(context.Context) (bool, error) {
		close(done)
		return true, nil
	}, processor.WithObserver(obs))
	if err != nil {
		t.Fatalf("NewPeriodTask: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not run")
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	metrics := tt.collect(t)
	if got := sumValue(t, metrics, "processor.tasks", map[string]any{
		"processor.name":    "integration",
		"processor.outcome": "ok",
	}); got != 1 {
		t.Fatalf("tasks ok = %v, want 1", got)
	}
	if got := sumValue(t, metrics, "processor.running", map[string]any{"processor.name": "integration"}); got != 0 {
		t.Fatalf("running = %v, want 0", got)
	}
	if len(tt.spans.Ended()) != 2 {
		t.Fatalf("ended spans = %d, want 2", len(tt.spans.Ended()))
	}
}

func findSpan(t *testing.T, spans []sdktrace.ReadOnlySpan, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	for _, span := range spans {
		if span.Name() == name {
			return span
		}
	}
	t.Fatalf("span %q not found", name)
	return nil
}

func assertSpanAttrs(t *testing.T, attrs []attribute.KeyValue, want map[string]string) {
	t.Helper()
	got := make(map[string]string, len(attrs))
	for _, attr := range attrs {
		got[string(attr.Key)] = attr.Value.String()
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("span attribute %s = %q, want %q", key, got[key], value)
		}
	}
}

func attrsMatch(attrs attribute.Set, want map[string]any) bool {
	if attrs.Len() != len(want) {
		return false
	}
	for key, value := range want {
		attr, ok := attrs.Value(attribute.Key(key))
		if !ok {
			return false
		}
		switch v := value.(type) {
		case string:
			if attr.AsString() != v {
				return false
			}
		case int:
			if attr.AsInt64() != int64(v) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func sumValue(t *testing.T, metrics map[string]metricdata.Metrics, name string, attrs map[string]any) int64 {
	t.Helper()

	m, ok := metrics[name]
	if !ok {
		return 0
	}
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("metric %s is not int64 sum", name)
	}
	var total int64
	for _, point := range sum.DataPoints {
		if attrsMatch(point.Attributes, attrs) {
			total += point.Value
		}
	}
	return total
}

func histogramCount(t *testing.T, metrics map[string]metricdata.Metrics, name string, attrs map[string]any) uint64 {
	t.Helper()

	m, ok := metrics[name]
	if !ok {
		return 0
	}
	switch hist := m.Data.(type) {
	case metricdata.Histogram[float64]:
		var total uint64
		for _, point := range hist.DataPoints {
			if attrsMatch(point.Attributes, attrs) {
				total += point.Count
			}
		}
		return total
	case metricdata.Histogram[int64]:
		var total uint64
		for _, point := range hist.DataPoints {
			if attrsMatch(point.Attributes, attrs) {
				total += point.Count
			}
		}
		return total
	default:
		t.Fatalf("metric %s is not histogram: %T", name, m.Data)
		return 0
	}
}
