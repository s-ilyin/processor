package processor

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func FuzzConfigValidate(f *testing.F) {
	f.Add("processor", int64(time.Second), int64(time.Second), int64(0),
		int64(time.Second), int64(30*time.Second), 0.2, 1, 1)
	f.Add("", int64(0), int64(0), int64(-1),
		int64(-1), int64(0), -1.0, 0, 0)
	f.Add("processor", int64(time.Millisecond), int64(time.Second), int64(time.Second),
		int64(time.Millisecond), int64(time.Second), math.NaN(), 2, 4)

	handler := func(context.Context) (bool, error) { return true, nil }

	f.Fuzz(func(t *testing.T, name string, interval, timeout, taskTimeout, retryDelay, retryMaxDelay int64,
		jitter float64, maxAttempts, concurrency int,
	) {
		cfg := Config{
			Name:          name,
			Interval:      time.Duration(interval),
			Timeout:       time.Duration(timeout),
			TaskTimeout:   time.Duration(taskTimeout),
			RetryDelay:    time.Duration(retryDelay),
			RetryMaxDelay: time.Duration(retryMaxDelay),
			RetryJitter:   jitter,
			MaxAttempts:   maxAttempts,
			Concurrency:   concurrency,
		}

		validateErr := cfg.Validate()
		p, newErr := NewPeriodTask(cfg, handler)

		if validateErr != nil {
			require.ErrorIs(t, validateErr, ErrInvalidConfig)
			require.Nil(t, p)
			require.ErrorIs(t, newErr, ErrInvalidConfig)
			return
		}

		require.NoError(t, newErr)
		require.NotNil(t, p)
	})
}

func FuzzInvokeHandler(f *testing.F) {
	f.Add(false, true, "")
	f.Add(false, false, "handler error")
	f.Add(true, false, "boom")

	f.Fuzz(func(t *testing.T, panicFlag, wantWait bool, errText string) {
		var wantErr error
		if errText != "" {
			wantErr = errors.New(errText)
		}

		wait, panicErr, err := invokeHandler(context.Background(), func(context.Context) (bool, error) {
			if panicFlag {
				panic(errText)
			}
			return wantWait, wantErr
		})

		if panicFlag {
			require.False(t, wait)
			require.NoError(t, err)
			require.NotNil(t, panicErr)
			require.Equal(t, errText, panicErr.Value)
			require.NotEmpty(t, panicErr.Stack)
			return
		}

		require.Nil(t, panicErr)
		require.Equal(t, wantWait, wait)
		require.Equal(t, wantErr, err)
	})
}

func FuzzParallelHandlerAggregation(f *testing.F) {
	f.Add(uint8(0), uint16(0b1))
	f.Add(uint8(3), uint16(0b1111))
	f.Add(uint8(7), uint16(0b10101010))

	f.Fuzz(func(t *testing.T, rawConcurrency uint8, waitMask uint16) {
		concurrency := int(rawConcurrency%8) + 1

		var idx atomic.Int32
		wrapped := ParallelHandler(concurrency, func(context.Context) (bool, error) {
			i := int(idx.Add(1)) - 1
			return waitMask&(1<<uint(i)) != 0, nil
		})

		wait, err := wrapped(context.Background())
		require.NoError(t, err)

		wantWait := true
		for i := range concurrency {
			if waitMask&(1<<uint(i)) == 0 {
				wantWait = false
				break
			}
		}
		require.Equal(t, wantWait, wait)
	})
}
