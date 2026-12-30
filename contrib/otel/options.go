// Package otelprocessor предоставляет OpenTelemetry-адаптер наблюдаемости
// processor.
//
// Пакет не добавляется в зависимости ядра processor и подключается отдельным
// Go-модулем.
package otelprocessor

import "go.opentelemetry.io/otel/trace"

const defaultInstrumentationName = "github.com/s-ilyin/processor/contrib/otel"

type options struct {
	instrumentationName string
	spanKind            trace.SpanKind
}

func defaultOptions() options {
	return options{
		instrumentationName: defaultInstrumentationName,
		spanKind:            trace.SpanKindInternal,
	}
}

// Option настраивает OTel-адаптер.
type Option func(*options)

// WithInstrumentationName задаёт имя instrumentation scope для tracer и meter,
// которые создаются из глобальных провайдеров, если в NewObserver переданы nil.
// Пустое значение игнорируется.
func WithInstrumentationName(name string) Option {
	return func(o *options) {
		if name != "" {
			o.instrumentationName = name
		}
	}
}

// WithSpanKind задаёт trace.SpanKind для span'ов процессора.
// По умолчанию используется trace.SpanKindInternal.
func WithSpanKind(kind trace.SpanKind) Option {
	return func(o *options) {
		o.spanKind = kind
	}
}
