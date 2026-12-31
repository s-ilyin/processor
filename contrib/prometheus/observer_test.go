package prometheus_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/s-ilyin/processor"
	processorprom "github.com/s-ilyin/processor/contrib/prometheus"
)

func TestNewObserverRegistersAndRejectsDuplicates(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := processorprom.NewObserver(reg)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	if obs == nil {
		t.Fatal("NewObserver returned nil observer")
	}

	if _, err := processorprom.NewObserver(reg); err == nil {
		t.Fatal("NewObserver on same registry returned nil error")
	}

	obs.StartProcessor(context.Background(), processor.ProcessorInfo{Name: "p"})

	// Первый набор метрик не должен пострадать от неудачной регистрации
	// второго.
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	if len(families) == 0 {
		t.Fatal("registry is empty after duplicate registration attempt")
	}
}

func TestNewObserverDefaultRegistererAndOptions(t *testing.T) {
	// Используем отдельный реестр, чтобы не трогать глобальный.
	reg := prometheus.NewRegistry()
	obs, err := processorprom.NewObserver(reg,
		processorprom.WithNamespace("jobs"),
		processorprom.WithDurationBuckets([]float64{1, 0.5}),
		processorprom.WithAttemptBuckets([]float64{3, 1}),
		nil,
	)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	ctx, finish := obs.StartTask(context.Background(), processor.TaskInfo{Processor: "p"})
	if ctx == nil {
		t.Fatal("StartTask returned nil context")
	}
	finish(processor.TaskResult{Attempts: 1})
	finish(processor.TaskResult{Attempts: 1}) // повторный вызов безопасен

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	found := false
	for _, f := range families {
		if f.GetName() == "jobs_tasks_total" {
			found = true
		}
	}
	if !found {
		t.Fatal("jobs_tasks_total not found")
	}
}

func TestObserverLifecycleAndTaskMetrics(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := processorprom.NewObserver(reg, processorprom.WithDurationBuckets([]float64{1}))
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	obs.StartProcessor(context.Background(), processor.ProcessorInfo{Name: "p"})
	if got := metricValue(t, reg, "processor_running", map[string]string{"processor": "p"}); got != 1 {
		t.Fatalf("running after start = %v, want 1", got)
	}

	ctx, finish := obs.StartTask(context.Background(), processor.TaskInfo{Processor: "p"})
	if got := metricValue(t, reg, "processor_tasks_in_flight", map[string]string{"processor": "p"}); got != 1 {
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
	finishAttempt(nil)

	finish(processor.TaskResult{Err: errors.New("boom"), Attempts: 3, Wait: true})
	finish(processor.TaskResult{Attempts: 1})

	if got := metricValue(t, reg, "processor_tasks_in_flight", map[string]string{"processor": "p"}); got != 0 {
		t.Fatalf("in_flight after finish = %v, want 0", got)
	}
	if got := metricValue(t, reg, "processor_tasks_total", map[string]string{"processor": "p", "outcome": "error"}); got != 1 {
		t.Fatalf("error tasks = %v, want 1", got)
	}
	if got := metricValue(t, reg, "processor_retries_total", map[string]string{"processor": "p"}); got != 2 {
		t.Fatalf("retries = %v, want 2", got)
	}
	if got := histogramCount(t, reg, "processor_task_duration_seconds", map[string]string{"processor": "p"}); got != 1 {
		t.Fatalf("task duration count = %d, want 1", got)
	}
	if got := histogramCount(t, reg, "processor_attempt_duration_seconds", map[string]string{"processor": "p"}); got != 1 {
		t.Fatalf("attempt duration count = %d, want 1", got)
	}
	if got := histogramCount(t, reg, "processor_task_attempts", map[string]string{"processor": "p"}); got != 1 {
		t.Fatalf("task attempts count = %d, want 1", got)
	}

	// Успешная задача обновляет last_success_timestamp_seconds.
	_, finishOK := obs.StartTask(context.Background(), processor.TaskInfo{Processor: "p"})
	finishOK(processor.TaskResult{Attempts: 1})
	if got := metricValue(t, reg, "processor_last_success_timestamp_seconds", map[string]string{"processor": "p"}); got <= 0 {
		t.Fatalf("last success timestamp = %v, want > 0", got)
	}
	if got := metricValue(t, reg, "processor_tasks_total", map[string]string{"processor": "p", "outcome": "ok"}); got != 1 {
		t.Fatalf("ok tasks = %v, want 1", got)
	}

	// Паника классифицируется отдельно от обычной ошибки.
	_, finishPanic := obs.StartTask(context.Background(), processor.TaskInfo{Processor: "p"})
	finishPanic(processor.TaskResult{
		Err:      &processor.PanicError{Value: "boom"},
		Panicked: true,
		Attempts: 1,
	})
	if got := metricValue(t, reg, "processor_tasks_total", map[string]string{"processor": "p", "outcome": "panic"}); got != 1 {
		t.Fatalf("panic tasks = %v, want 1", got)
	}

	// TaskSkipped больше не пишет метрику, но остаётся частью интерфейса.
	obs.TaskSkipped(context.Background(), processor.SkipInfo{
		Processor: "p",
		Reason:    processor.SkipReasonDisabled,
	})
	if families, err := reg.Gather(); err != nil {
		t.Fatalf("Gather: %v", err)
	} else {
		for _, family := range families {
			if family.GetName() == "processor_skipped_total" {
				t.Fatal("processor_skipped_total must not be registered")
			}
		}
	}

	obs.StopProcessor(context.Background(), processor.ProcessorInfo{Name: "p"})
	if got := metricValue(t, reg, "processor_running", map[string]string{"processor": "p"}); got != 0 {
		t.Fatalf("running after stop = %v, want 0", got)
	}
}

func TestObserverWithProcessor(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := processorprom.NewObserver(reg)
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

	if got := metricValue(t, reg, "processor_tasks_total", map[string]string{
		"processor": "integration",
		"outcome":   "ok",
	}); got != 1 {
		t.Fatalf("tasks_total = %v, want 1", got)
	}
	if got := metricValue(t, reg, "processor_running", map[string]string{"processor": "integration"}); got != 0 {
		t.Fatalf("running = %v, want 0", got)
	}
}

func findMetric(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) *dto.Metric {
	t.Helper()

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if labelsMatch(metric.GetLabel(), labels) {
				return metric
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found", name, labels)
	return nil
}

func labelsMatch(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, pair := range pairs {
		if want[pair.GetName()] != pair.GetValue() {
			return false
		}
	}
	return true
}

func metricValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()

	metric := findMetric(t, reg, name, labels)
	switch {
	case metric.Counter != nil:
		return metric.Counter.GetValue()
	case metric.Gauge != nil:
		return metric.Gauge.GetValue()
	case metric.Untyped != nil:
		return metric.Untyped.GetValue()
	default:
		t.Fatalf("metric %s is not counter/gauge", name)
		return 0
	}
}

func histogramCount(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) uint64 {
	t.Helper()

	metric := findMetric(t, reg, name, labels)
	if metric.Histogram == nil {
		t.Fatalf("metric %s is not histogram", name)
	}
	return metric.Histogram.GetSampleCount()
}
