package processor

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkRetryDelay(b *testing.B) {
	cases := []struct {
		name   string
		jitter float64
	}{
		{name: "jitter=0", jitter: 0},
		{name: "jitter=0.2", jitter: 0.2},
	}

	for _, bc := range cases {
		b.Run(bc.name, func(b *testing.B) {
			cfg := testConfig("bench-retry")
			cfg.MaxAttempts = 10
			cfg.RetryDelay = time.Second
			cfg.RetryMaxDelay = 30 * time.Second
			cfg.RetryJitter = bc.jitter
			p := &Processor{config: cfg}

			b.ReportAllocs()
			for b.Loop() {
				_ = p.retryDelay(5)
			}
		})
	}
}

func BenchmarkParallelHandler(b *testing.B) {
	for _, concurrency := range []int{1, 4, 16} {
		b.Run("concurrency="+strconv.Itoa(concurrency), func(b *testing.B) {
			wrapped := ParallelHandler(concurrency, func(context.Context) (bool, error) {
				return true, nil
			})

			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				wait, err := wrapped(ctx)
				if err != nil {
					b.Fatal(err)
				}
				if !wait {
					b.Fatal("expected wait=true")
				}
			}
		})
	}
}

func BenchmarkParallelHandlerWithWork(b *testing.B) {
	works := []time.Duration{time.Millisecond, 10 * time.Millisecond, 100 * time.Millisecond}
	concurrencies := []int{1, 4, 16}

	for _, work := range works {
		for _, concurrency := range concurrencies {
			b.Run("concurrency="+strconv.Itoa(concurrency)+"/work="+work.String(), func(b *testing.B) {
				wrapped := ParallelHandler(concurrency, func(ctx context.Context) (bool, error) {
					if err := simulateWork(ctx, work); err != nil {
						return true, err
					}
					return true, nil
				})

				ctx := context.Background()
				b.ReportAllocs()
				for b.Loop() {
					wait, err := wrapped(ctx)
					if err != nil {
						b.Fatal(err)
					}
					if !wait {
						b.Fatal("expected wait=true")
					}
				}
			})
		}
	}
}

func BenchmarkProcessor(b *testing.B) {
	works := []time.Duration{0, time.Millisecond, 10 * time.Millisecond, 100 * time.Millisecond}
	concurrencies := []int{1, 4, 16}

	for _, work := range works {
		for _, concurrency := range concurrencies {
			b.Run("concurrency="+strconv.Itoa(concurrency)+"/work="+work.String(), func(b *testing.B) {
				cfg := testConfig("bench-processor")
				cfg.Interval = time.Hour
				cfg.Concurrency = concurrency

				var (
					calls     atomic.Int64
					closeOnce sync.Once
				)
				target := int64(b.N)
				done := make(chan struct{})

				p, err := NewPeriodTask(cfg, func(ctx context.Context) (bool, error) {
					n := calls.Add(1)
					if n > target {
						return true, nil
					}
					if err := simulateWork(ctx, work); err != nil {
						return true, err
					}
					if n == target {
						closeOnce.Do(func() { close(done) })
					}
					return n >= target, nil
				})
				if err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				b.ResetTimer()
				if err := p.Start(context.Background()); err != nil {
					b.Fatal(err)
				}
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					b.Fatal("processor did not complete iterations")
				}
				b.StopTimer()
				if err := p.Stop(context.Background()); err != nil {
					b.Fatal(err)
				}
			})
		}
	}
}

// simulateWork имитирует ожидание внешнего I/O (БД, сеть) без нагрузки на CPU.
func simulateWork(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
