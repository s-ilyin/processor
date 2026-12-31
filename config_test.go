package processor

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func testConfig(name string) Config {
	cfg := DefaultConfig()
	cfg.Name = name
	cfg.RetryJitter = 0
	return cfg
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	valid := DefaultConfig()
	valid.Name = "processor"
	require.NoError(t, valid.Validate())

	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{name: "empty name", mutate: func(c *Config) { c.Name = "" }},
		{name: "blank name", mutate: func(c *Config) { c.Name = "   " }},
		{name: "zero interval", mutate: func(c *Config) { c.Interval = 0 }},
		{name: "negative interval", mutate: func(c *Config) { c.Interval = -time.Second }},
		{name: "zero timeout", mutate: func(c *Config) { c.Timeout = 0 }},
		{name: "negative task timeout", mutate: func(c *Config) { c.TaskTimeout = -time.Second }},
		{name: "negative retry delay", mutate: func(c *Config) { c.RetryDelay = -time.Second }},
		{name: "zero retry delay with retries", mutate: func(c *Config) {
			c.MaxAttempts = 2
			c.RetryDelay = 0
		}},
		{name: "zero retry max delay", mutate: func(c *Config) { c.RetryMaxDelay = 0 }},
		{name: "retry max less than delay", mutate: func(c *Config) {
			c.RetryDelay = time.Second
			c.RetryMaxDelay = time.Millisecond
		}},
		{name: "negative jitter", mutate: func(c *Config) { c.RetryJitter = -0.1 }},
		{name: "jitter above one", mutate: func(c *Config) { c.RetryJitter = 1.1 }},
		{name: "NaN jitter", mutate: func(c *Config) { c.RetryJitter = math.NaN() }},
		{name: "zero max attempts", mutate: func(c *Config) { c.MaxAttempts = 0 }},
		{name: "zero concurrency", mutate: func(c *Config) { c.Concurrency = 0 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			cfg.Name = "processor"
			tt.mutate(&cfg)
			err := cfg.Validate()
			require.ErrorIs(t, err, ErrInvalidConfig)
		})
	}
}

func TestNewPeriodTaskValidation(t *testing.T) {
	t.Parallel()

	handler := func(context.Context) (bool, error) { return true, nil }

	t.Run("invalid config", func(t *testing.T) {
		t.Parallel()
		cfg := DefaultConfig()
		cfg.Name = ""
		p, err := NewPeriodTask(cfg, handler)
		require.Nil(t, p)
		require.ErrorIs(t, err, ErrInvalidConfig)
	})

	t.Run("nil handler", func(t *testing.T) {
		t.Parallel()
		cfg := DefaultConfig()
		cfg.Name = "processor"
		p, err := NewPeriodTask(cfg, nil)
		require.Nil(t, p)
		require.ErrorIs(t, err, ErrNilHandler)
	})

	t.Run("nil observer falls back to nop", func(t *testing.T) {
		t.Parallel()
		cfg := DefaultConfig()
		cfg.Name = "processor"
		p, err := NewPeriodTask(cfg, handler, nil,
			WithObserver(nil), WithRetryIf(nil), WithEnable(nil),
			WithObserverPanicHandler(nil),
		)
		require.NoError(t, err)
		require.NotNil(t, p)
		require.IsType(t, NopObserver{}, p.observer)
		require.Nil(t, p.enable)
	})

	t.Run("retryIf default retries all", func(t *testing.T) {
		t.Parallel()
		cfg := DefaultConfig()
		cfg.Name = "processor"
		p, err := NewPeriodTask(cfg, handler)
		require.NoError(t, err)
		require.True(t, p.retryIf(errors.New("boom")))
	})
}

func TestDefaultConfigValues(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	require.Empty(t, cfg.Name)
	require.ErrorIs(t, cfg.Validate(), ErrInvalidConfig)
	require.Equal(t, DefaultInterval, cfg.Interval)
	require.Equal(t, DefaultTimeout, cfg.Timeout)
	require.Equal(t, DefaultTaskTimeout, cfg.TaskTimeout)
	require.Equal(t, DefaultRetryDelay, cfg.RetryDelay)
	require.Equal(t, DefaultRetryMaxDelay, cfg.RetryMaxDelay)
	require.InDelta(t, DefaultRetryJitter, cfg.RetryJitter, 1e-9)
	require.Equal(t, DefaultMaxAttempts, cfg.MaxAttempts)
	require.Equal(t, DefaultConcurrency, cfg.Concurrency)
}
