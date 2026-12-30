package prometheus

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/s-ilyin/processor"
)

const labelProcessor = "processor"

// Observer реализует processor.Observer и записывает Prometheus-метрики.
//
// Метрики:
//   - <ns>_tasks_total{processor, outcome="ok|error|panic"};
//   - <ns>_task_duration_seconds{processor};
//   - <ns>_task_attempts{processor};
//   - <ns>_attempt_duration_seconds{processor};
//   - <ns>_retries_total{processor};
//   - <ns>_tasks_in_flight{processor};
//   - <ns>_running{processor};
//   - <ns>_skipped_total{processor, reason};
//   - <ns>_last_success_timestamp_seconds{processor}.
//
// По умолчанию <ns> = "processor".
type Observer struct {
	tasksTotal           *prometheus.CounterVec
	taskDuration         *prometheus.HistogramVec
	taskAttempts         *prometheus.HistogramVec
	attemptDuration      *prometheus.HistogramVec
	retriesTotal         *prometheus.CounterVec
	tasksInFlight        *prometheus.GaugeVec
	running              *prometheus.GaugeVec
	skippedTotal         *prometheus.CounterVec
	lastSuccessTimestamp *prometheus.GaugeVec
}

var _ processor.Observer = (*Observer)(nil)

// NewObserver создаёт Observer, регистрирует его метрики в reg и возвращает
// готовый processor.Observer. Если reg == nil, используется
// prometheus.DefaultRegisterer. При ошибке регистрации уже
// зарегистрированные коллекторы откатываются.
func NewObserver(reg prometheus.Registerer, opts ...Option) (*Observer, error) {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}

	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	observer := &Observer{
		tasksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "tasks_total",
			Help:      "Total number of completed processor tasks by outcome.",
		}, []string{labelProcessor, "outcome"}),
		taskDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "task_duration_seconds",
			Help:      "Duration of processor tasks in seconds, including retries.",
			Buckets:   cfg.durationBuckets,
		}, []string{labelProcessor}),
		taskAttempts: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "task_attempts",
			Help:      "Number of handler attempts performed per processor task.",
			Buckets:   cfg.attemptBuckets,
		}, []string{labelProcessor}),
		attemptDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "attempt_duration_seconds",
			Help:      "Duration of a single processor handler attempt in seconds.",
			Buckets:   cfg.durationBuckets,
		}, []string{labelProcessor}),
		retriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "retries_total",
			Help:      "Total number of processor task retries.",
		}, []string{labelProcessor}),
		tasksInFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: cfg.namespace,
			Name:      "tasks_in_flight",
			Help:      "Number of processor tasks currently in flight.",
		}, []string{labelProcessor}),
		running: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: cfg.namespace,
			Name:      "running",
			Help:      "Whether the processor is currently running (1) or not (0).",
		}, []string{labelProcessor}),
		skippedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "skipped_total",
			Help:      "Total number of skipped processor schedule ticks by reason.",
		}, []string{labelProcessor, "reason"}),
		lastSuccessTimestamp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: cfg.namespace,
			Name:      "last_success_timestamp_seconds",
			Help:      "Unix timestamp of the last successful processor task.",
		}, []string{labelProcessor}),
	}

	collectors := []prometheus.Collector{
		observer.tasksTotal,
		observer.taskDuration,
		observer.taskAttempts,
		observer.attemptDuration,
		observer.retriesTotal,
		observer.tasksInFlight,
		observer.running,
		observer.skippedTotal,
		observer.lastSuccessTimestamp,
	}
	for i, collector := range collectors {
		if err := reg.Register(collector); err != nil {
			for _, registered := range collectors[:i] {
				reg.Unregister(registered)
			}
			return nil, fmt.Errorf("register processor prometheus metrics: %w", err)
		}
	}

	return observer, nil
}

// StartProcessor реализует processor.Observer.
func (o *Observer) StartProcessor(_ context.Context, info processor.ProcessorInfo) {
	o.running.WithLabelValues(info.Name).Set(1)
}

// StopProcessor реализует processor.Observer.
func (o *Observer) StopProcessor(_ context.Context, info processor.ProcessorInfo) {
	o.running.WithLabelValues(info.Name).Set(0)
}

// StartTask реализует processor.Observer.
func (o *Observer) StartTask(ctx context.Context, info processor.TaskInfo) (context.Context, func(processor.TaskResult)) {
	name := info.Processor
	startedAt := time.Now()
	o.tasksInFlight.WithLabelValues(name).Inc()

	var once sync.Once
	return ctx, func(result processor.TaskResult) {
		once.Do(func() {
			o.tasksInFlight.WithLabelValues(name).Dec()
			o.taskDuration.WithLabelValues(name).Observe(time.Since(startedAt).Seconds())
			if result.Attempts > 0 {
				o.taskAttempts.WithLabelValues(name).Observe(float64(result.Attempts))
			}
			if result.Attempts > 1 {
				o.retriesTotal.WithLabelValues(name).Add(float64(result.Attempts - 1))
			}

			outcome := taskOutcome(result)
			o.tasksTotal.WithLabelValues(name, outcome).Inc()
			if outcome == "ok" {
				o.lastSuccessTimestamp.WithLabelValues(name).
					Set(float64(time.Now().UnixNano()) / float64(time.Second))
			}
		})
	}
}

// StartAttempt реализует processor.Observer.
func (o *Observer) StartAttempt(ctx context.Context, info processor.AttemptInfo) (context.Context, func(error)) {
	name := info.Processor
	startedAt := time.Now()

	var once sync.Once
	return ctx, func(error) {
		once.Do(func() {
			o.attemptDuration.WithLabelValues(name).Observe(time.Since(startedAt).Seconds())
		})
	}
}

// TaskSkipped реализует processor.Observer.
func (o *Observer) TaskSkipped(_ context.Context, info processor.SkipInfo) {
	o.skippedTotal.WithLabelValues(info.Processor, string(info.Reason)).Inc()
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
