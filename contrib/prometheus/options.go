// Package prometheus предоставляет Prometheus-адаптер наблюдаемости processor.
//
// Пакет не добавляется в зависимости ядра processor и подключается отдельным
// Go-модулем.
package prometheus

import (
	"slices"

	"github.com/prometheus/client_golang/prometheus"
)

const defaultNamespace = "processor"

var defaultAttemptBuckets = []float64{1, 2, 3, 4, 5, 10, 20, 50}

type options struct {
	namespace       string
	durationBuckets []float64
	attemptBuckets  []float64
}

func defaultOptions() options {
	return options{
		namespace:       defaultNamespace,
		durationBuckets: append([]float64(nil), prometheus.DefBuckets...),
		attemptBuckets:  append([]float64(nil), defaultAttemptBuckets...),
	}
}

// Option настраивает Prometheus-адаптер.
type Option func(*options)

// WithNamespace задаёт префикс имён метрик. По умолчанию используется
// "processor". Пустое значение игнорируется.
func WithNamespace(namespace string) Option {
	return func(o *options) {
		if namespace != "" {
			o.namespace = namespace
		}
	}
}

// WithDurationBuckets задаёт корзины гистограмм длительности в секундах.
// Пустой список игнорируется.
func WithDurationBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.durationBuckets = append([]float64(nil), buckets...)
			slices.Sort(o.durationBuckets)
		}
	}
}

// WithAttemptBuckets задаёт корзины гистограммы числа попыток задачи.
// Пустой список игнорируется.
func WithAttemptBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.attemptBuckets = append([]float64(nil), buckets...)
			slices.Sort(o.attemptBuckets)
		}
	}
}
