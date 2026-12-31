// Package processor предоставляет планировщик периодических задач с
// контролем конкурентности, повторами и подключаемой наблюдаемостью.
package processor

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	// DefaultInterval — пауза cooldown тикета после задачи по умолчанию.
	DefaultInterval = 5 * time.Second
	// DefaultMaxAttempts — число попыток выполнения handler по умолчанию.
	DefaultMaxAttempts = 1
	// DefaultConcurrency — число тикетов-слотов по умолчанию.
	DefaultConcurrency = 1
	// DefaultTimeout — таймаут одной попытки handler по умолчанию.
	DefaultTimeout = 30 * time.Second
	// DefaultTaskTimeout — общий таймаут задачи по умолчанию
	// (0 — без общего ограничения).
	DefaultTaskTimeout time.Duration = 0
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

	// Interval — пауза cooldown для тикета после задачи с wait=true или
	// ошибкой. Отсчитывается от завершения задачи этого тикета. Должен быть > 0.
	Interval time.Duration

	// Timeout — таймаут одной попытки выполнения handler. Должен быть > 0.
	Timeout time.Duration

	// TaskTimeout — общий таймаут задачи, включая все попытки и задержки
	// между ними. 0 — без общего ограничения. Должен быть >= 0.
	TaskTimeout time.Duration

	// RetryDelay — базовая задержка перед первым повтором. Должна быть >= 0,
	// а при MaxAttempts > 1 — > 0, чтобы исключить плотный цикл повторов.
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

	// Concurrency — число независимых тикетов-слотов. На старте все тикеты
	// готовы и запускают задачи одновременно; каждый тикет после wait=false
	// сразу берёт следующую задачу, а после wait=true уходит в cooldown на
	// Interval. Должно быть >= 1.
	Concurrency int
}

// DefaultConfig возвращает конфигурацию с разумными значениями по умолчанию.
func DefaultConfig() Config {
	return Config{
		Interval:      DefaultInterval,
		Timeout:       DefaultTimeout,
		TaskTimeout:   DefaultTaskTimeout,
		RetryDelay:    DefaultRetryDelay,
		RetryMaxDelay: DefaultRetryMaxDelay,
		RetryJitter:   DefaultRetryJitter,
		MaxAttempts:   DefaultMaxAttempts,
		Concurrency:   DefaultConcurrency,
	}
}

// Validate проверяет корректность конфигурации.
//
//nolint:gocritic // Config — публичное значение, Validate вызывается и на литералах
func (c Config) Validate() error {
	if err := validateScheduling(&c); err != nil {
		return err
	}
	return validateRetry(&c)
}

func validateScheduling(c *Config) error {
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("%w: name is required", ErrInvalidConfig)
	}
	if c.Interval <= 0 {
		return fmt.Errorf("%w: interval must be > 0", ErrInvalidConfig)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("%w: timeout must be > 0", ErrInvalidConfig)
	}
	if c.TaskTimeout < 0 {
		return fmt.Errorf("%w: task timeout must be >= 0", ErrInvalidConfig)
	}
	if c.Concurrency < 1 {
		return fmt.Errorf("%w: concurrency must be >= 1", ErrInvalidConfig)
	}
	return nil
}

func validateRetry(c *Config) error {
	if c.RetryDelay < 0 {
		return fmt.Errorf("%w: retry delay must be >= 0", ErrInvalidConfig)
	}
	if c.RetryMaxDelay <= 0 {
		return fmt.Errorf("%w: retry max delay must be > 0", ErrInvalidConfig)
	}
	if c.RetryMaxDelay < c.RetryDelay {
		return fmt.Errorf("%w: retry max delay must be >= retry delay", ErrInvalidConfig)
	}
	if math.IsNaN(c.RetryJitter) || c.RetryJitter < 0 || c.RetryJitter > 1 {
		return fmt.Errorf("%w: retry jitter must be in [0, 1]", ErrInvalidConfig)
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("%w: max attempts must be >= 1", ErrInvalidConfig)
	}
	if c.MaxAttempts > 1 && c.RetryDelay == 0 {
		return fmt.Errorf("%w: retry delay must be > 0 when max attempts > 1", ErrInvalidConfig)
	}
	return nil
}
