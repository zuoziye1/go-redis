package redislock

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const ttl = 300 * time.Millisecond

func setup(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	m := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: m.Addr(), MaxRetries: -1})
	t.Cleanup(func() { c.Close() })
	// miniredis 的 TTL 需要手动推进
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		last := time.Now()
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				now := time.Now()
				m.FastForward(now.Sub(last))
				last = now
			}
		}
	}()
	return m, c
}

func must(t *testing.T, c *redis.Client) *Lock {
	l, err := TryLock(context.Background(), c, "k", ttl)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestRenewAndUnlock(t *testing.T) {
	t.Parallel()
	m, c := setup(t)
	l := must(t, c)
	time.Sleep(4 * ttl)
	if _, err := TryLock(context.Background(), c, "k", ttl); !errors.Is(err, ErrNotAcquired) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := l.Unlock(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if m.Exists("k") {
		t.Fatal("not released")
	}
}

func TestCrashExpires(t *testing.T) {
	t.Parallel()
	m, c := setup(t)
	l := must(t, c)
	// 只停看门狗、不解锁，模拟进程宕机
	l.stopDog()
	time.Sleep(2 * ttl)
	if m.Exists("k") {
		t.Fatal("not expired")
	}
}

func TestStolen(t *testing.T) {
	t.Parallel()
	m, c := setup(t)
	l := must(t, c)
	m.Set("k", "other")
	m.SetTTL("k", time.Hour)
	select {
	case <-l.Context().Done():
	case <-time.After(ttl):
		t.Fatal("not notified")
	}
	if !errors.Is(context.Cause(l.Context()), ErrLockLost) || !errors.Is(l.Unlock(context.Background()), ErrLockLost) {
		t.Fatal("want lost")
	}
	if v, _ := m.Get("k"); v != "other" || m.TTL("k") < 50*time.Minute {
		t.Fatal("touched other's lock")
	}
}

func TestTransientError(t *testing.T) {
	t.Parallel()
	m, c := setup(t)
	l := must(t, c)
	time.Sleep(ttl / 4)
	m.SetError("boom")
	time.Sleep(ttl / 3)
	m.SetError("")
	time.Sleep(2 * ttl)
	if l.Context().Err() != nil {
		t.Fatal("should survive")
	}
	if err := l.Unlock(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPersistentError(t *testing.T) {
	t.Parallel()
	m, c := setup(t)
	l := must(t, c)
	m.SetError("boom")
	time.Sleep(ttl * 3 / 2)
	if !errors.Is(context.Cause(l.Context()), ErrLockLost) {
		t.Fatal("want lost")
	}
}

func TestDoMutex(t *testing.T) {
	t.Parallel()
	_, c := setup(t)
	var in, total int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := Do(context.Background(), c, "k", ttl, 10*time.Second, func(context.Context) error {
				if atomic.AddInt32(&in, 1) != 1 {
					t.Error("overlap")
				}
				time.Sleep(20 * time.Millisecond)
				atomic.AddInt32(&in, -1)
				atomic.AddInt32(&total, 1)
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if total != 8 {
		t.Fatal(total)
	}
}
