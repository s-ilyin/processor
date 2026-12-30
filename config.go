// Package processor предоставляет планировщик периодических задач с
// контролем конкурентности, повторами и подключаемой наблюдаемостью.
package processor

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultInterval — интервал между плановыми запусками по умолчанию.
	DefaultInterval = 5 * time.Second
	// DefaultMaxAttempts — число попыток выполнения handler по умолчанию.
	DefaultMaxAttempts = 1
	// DefaultConcurrency — максимальное число одновременных задач по умолчанию.
	DefaultConcurrency = 1
	// DefaultTimeout — таймаут одной попытки handler по умолчанию.
	DefaultTimeout = 30 * time.Second
	// DefaultName — имя процессора по умолчанию.
	DefaultName = "DEFAULT"
	// DefaultRetryDelay — базовая задержка перед повтором по умолчанию.
	DefaultRetryDelay = time.Second
	// DefaultRetryMaxDelay — максимальная задержка перед повтором по умолчанию.
	DefaultRetryMaxDelay = 30 * time.Second
	// DefaultRetryJitter — доля уменьшения задержки повтора по умолчанию.
	DefaultRetryJitter = 0.2
)

// ErrInvalidConfig — ошибка валидации Config.
var ErrInvalidConfig = errors.New("processor: invalid config")

// Config описывает параметры периодического процессора.
//
// Значения не подставляются автоматически: используйте DefaultConfig как
// отправную точку и меняйте нужные поля. Некорректные значения отклоняются
// методом Validate и конструктором NewPeriodTask.
type Config struct {
	// Name — уникальное имя процессора. Используется в наблюдаемости и
	// должно быть непустым.
	Name string

	// Interval — интервал между плановыми запусками, а также пауза перед
	// следующей попыткой после handler с wait=true. Должен быть > 0.
	Interval time.Duration

	// Timeout — таймаут одной попытки выполнения handler. Должен быть > 0.
	Timeout time.Duration

	// RetryDelay — базовая задержка перед первым повтором. Должна быть >= 0.
	RetryDelay time.Duration

	// RetryMaxDelay — максимальная задержка перед повтором. Должна быть
	// >= RetryDelay.
	RetryMaxDelay time.Duration

	// RetryJitter — доля случайного уменьшения задержки повтора в диапазоне
	// [0, 1]. Итоговая задержка лежит в [delay*(1-jitter), delay].
	RetryJitter float64

	// MaxAttempts — общее число попыток выполнения handler, включая первую.
	// Должно быть >= 1.
	MaxAttempts int

	// Concurrency — максимальное число одновременно выполняющихся задач.
	// Должно быть >= 1.
	Concurrency int
}

// DefaultConfig возвращает конфигурацию с разумными значениями по умолчанию.
func DefaultConfig() Config {
	return Config{
		Name:          DefaultName,
		Interval:      DefaultInterval,
		Timeout:       DefaultTimeout,
		RetryDelay:    DefaultRetryDelay,
		RetryMaxDelay: DefaultRetryMaxDelay,
		RetryJitter:   DefaultRetryJitter,
		MaxAttempts:   DefaultMaxAttempts,
		Concurrency:   DefaultConcurrency,
	}
}

// Validate проверяет корректность конфигурации.
func (c Config) Validate() error {
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("%w: name is required", ErrInvalidConfig)
	}
	if c.Interval <= 0 {
		return fmt.Errorf("%w: interval must be > 0", ErrInvalidConfig)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("%w: timeout must be > 0", ErrInvalidConfig)
	}
	if c.RetryDelay < 0 {
		return fmt.Errorf("%w: retry delay must be >= 0", ErrInvalidConfig)
	}
	if c.RetryMaxDelay <= 0 {
		return fmt.Errorf("%w: retry max delay must be > 0", ErrInvalidConfig)
	}
	if c.RetryMaxDelay < c.RetryDelay {
		return fmt.Errorf("%w: retry max delay must be >= retry delay", ErrInvalidConfig)
	}
	if c.RetryJitter < 0 || c.RetryJitter > 1 {
		return fmt.Errorf("%w: retry jitter must be in [0, 1]", ErrInvalidConfig)
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("%w: max attempts must be >= 1", ErrInvalidConfig)
	}
	if c.Concurrency < 1 {
		return fmt.Errorf("%w: concurrency must be >= 1", ErrInvalidConfig)
	}
	return nil
}
