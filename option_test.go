package processor

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOnlyErrorWait(t *testing.T) {
	t.Run("success without error", func(t *testing.T) {
		f := func(_ context.Context) error {
			return nil
		}
		wrapped := OnlyErrorWait(f)
		ctx := context.Background()
		wait, err := wrapped(ctx)
		require.NoError(t, err)
		require.False(t, wait)
	})

	t.Run("error", func(t *testing.T) {
		expectedErr := errors.New("test error")
		f := func(_ context.Context) error {
			return expectedErr
		}
		wrapped := OnlyErrorWait(f)
		ctx := context.Background()
		wait, err := wrapped(ctx)
		require.Error(t, err)
		require.Equal(t, expectedErr, err)
		require.True(t, wait)
	})
}

func TestAlwaysWait(t *testing.T) {
	t.Run("success without error", func(t *testing.T) {
		f := func(_ context.Context) error {
			return nil
		}
		wrapped := AlwaysWait(f)
		ctx := context.Background()
		wait, err := wrapped(ctx)
		require.NoError(t, err)
		require.True(t, wait)
	})

	t.Run("error", func(t *testing.T) {
		expectedErr := errors.New("test error")
		f := func(_ context.Context) error {
			return expectedErr
		}
		wrapped := AlwaysWait(f)
		ctx := context.Background()
		wait, err := wrapped(ctx)
		require.Error(t, err)
		require.Equal(t, expectedErr, err)
		require.True(t, wait)
	})
}

func TestSkipWait(t *testing.T) {
	t.Run("success without error", func(t *testing.T) {
		f := func(_ context.Context) error {
			return nil
		}
		wrapped := SkipWait(f)
		ctx := context.Background()
		wait, err := wrapped(ctx)
		require.NoError(t, err)
		require.False(t, wait)
	})

	t.Run("error", func(t *testing.T) {
		expectedErr := errors.New("test error")
		f := func(_ context.Context) error {
			return expectedErr
		}
		wrapped := SkipWait(f)
		ctx := context.Background()
		wait, err := wrapped(ctx)
		require.Error(t, err)
		require.Equal(t, expectedErr, err)
		require.False(t, wait)
	})
}

func TestContextPropagation(t *testing.T) {
	type testKey string

	key := testKey("key")

	testFunc := func(wrapper func(func(context.Context) error) func(context.Context) (bool, error), name string) {
		t.Run(name, func(t *testing.T) {
			f := func(ctx context.Context) error {
				if ctx.Value(key) == nil {
					return errors.New("context value not found")
				}
				return nil
			}

			wrapped := wrapper(f)
			ctx := context.WithValue(context.Background(), key, "value")
			_, err := wrapped(ctx)
			require.NoError(t, err)
		})
	}

	testFunc(OnlyErrorWait, "OnlyErrorWait")
	testFunc(AlwaysWait, "AlwaysWait")
	testFunc(SkipWait, "SkipWait")
}

func TestPanicPropagation(t *testing.T) {
	testFunc := func(wrapper func(func(context.Context) error) func(context.Context) (bool, error), name string) {
		t.Run(name, func(t *testing.T) {
			f := func(_ context.Context) error {
				panic("test panic")
			}
			wrapped := wrapper(f)
			ctx := context.Background()
			require.Panics(t, func() { _, _ = wrapped(ctx) })
		})
	}

	testFunc(OnlyErrorWait, "OnlyErrorWait")
	testFunc(AlwaysWait, "AlwaysWait")
	testFunc(SkipWait, "SkipWait")
}

func TestWaitOnIdle(t *testing.T) {
	t.Run("processed without error", func(t *testing.T) {
		f := func(_ context.Context) (bool, error) {
			return true, nil
		}
		wrapped := WaitOnIdle(f)
		wait, err := wrapped(context.Background())
		require.NoError(t, err)
		require.False(t, wait)
	})

	t.Run("idle without error", func(t *testing.T) {
		f := func(_ context.Context) (bool, error) {
			return false, nil
		}
		wrapped := WaitOnIdle(f)
		wait, err := wrapped(context.Background())
		require.NoError(t, err)
		require.True(t, wait)
	})

	t.Run("error has priority over processed", func(t *testing.T) {
		expectedErr := errors.New("test error")
		for _, processed := range []bool{false, true} {
			f := func(_ context.Context) (bool, error) {
				return processed, expectedErr
			}
			wrapped := WaitOnIdle(f)
			wait, err := wrapped(context.Background())
			require.Error(t, err)
			require.Equal(t, expectedErr, err)
			require.True(t, wait)
		}
	})
}

func TestWaitOnIdleContextPropagation(t *testing.T) {
	type testKey string

	key := testKey("key")
	f := func(ctx context.Context) (bool, error) {
		if ctx.Value(key) == nil {
			return false, errors.New("context value not found")
		}
		return true, nil
	}

	wrapped := WaitOnIdle(f)
	ctx := context.WithValue(context.Background(), key, "value")
	wait, err := wrapped(ctx)
	require.NoError(t, err)
	require.False(t, wait)
}

func TestWaitOnIdlePanicPropagation(t *testing.T) {
	wrapped := WaitOnIdle(func(context.Context) (bool, error) {
		panic("test panic")
	})
	require.Panics(t, func() { _, _ = wrapped(context.Background()) })
}

func TestNilHandlerPanics(t *testing.T) {
	t.Run("OnlyErrorWait", func(t *testing.T) {
		var f func(context.Context) error
		require.PanicsWithValue(t, "processor: OnlyErrorWait: nil handler", func() {
			OnlyErrorWait(f)
		})
	})

	t.Run("AlwaysWait", func(t *testing.T) {
		var f func(context.Context) error
		require.PanicsWithValue(t, "processor: AlwaysWait: nil handler", func() {
			AlwaysWait(f)
		})
	})

	t.Run("SkipWait", func(t *testing.T) {
		var f func(context.Context) error
		require.PanicsWithValue(t, "processor: SkipWait: nil handler", func() {
			SkipWait(f)
		})
	})

	t.Run("WaitOnIdle", func(t *testing.T) {
		var f func(context.Context) (bool, error)
		require.PanicsWithValue(t, "processor: WaitOnIdle: nil handler", func() {
			WaitOnIdle(f)
		})
	})
}
