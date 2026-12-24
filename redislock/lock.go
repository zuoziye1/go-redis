// Package redislock 实现带看门狗的 Redis 分布式锁。
//
// 要解决的问题：锁的过期时间很难定准。设短了，业务没跑完锁就过期，别人会同时进来；
// 设长了，进程宕机后别人要等很久。
// 解决办法：过期时间设得较短，由后台协程（看门狗）定期续期。
// 进程活着就一直续，进程宕机则没人续期，锁到期自动释放。
//
// 主流程：TryLock 加锁 -> watchDog 续期 -> Unlock 解锁，Do 把三步封装在一起。
package redislock

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var (
	// ErrNotAcquired 锁被别人持有
	ErrNotAcquired = errors.New("redislock: not acquired")
	// ErrLockLost 持锁期间锁丢失
	ErrLockLost = errors.New("redislock: lock lost")
)

// 续期脚本：只有锁仍属于自己才延长过期时间。
// KEYS[1]=锁的 key，ARGV[1]=自己的 token，ARGV[2]=过期时间（毫秒）。
// 返回 1 表示续期成功，返回 0 表示锁已不属于自己。
//
// 为什么用 Lua：“比较 token”和“续期”必须是一个整体。拆成两条命令的话，
// 中间锁可能过期并被别人抢走，结果就是给别人的锁续期。
var renewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0`)

// 解锁脚本：只有锁仍属于自己才删除。
// 为什么不直接 DEL：自己卡顿太久时，锁可能已过期并被别人抢走，直接 DEL 会删掉别人的锁。
var unlockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0`)

// Lock 表示一次成功的加锁，不可重入
type Lock struct {
	client redis.UniversalClient
	key    string
	// 本次加锁的唯一标识，存为 Redis 的 value，续期和解锁时用它判断锁是不是自己的
	token string
	// 锁的过期时间，每次续期都会重置为这个值
	ttl time.Duration

	// 业务使用的 ctx，锁丢失时会被取消
	ctx    context.Context
	cancel context.CancelCauseFunc

	// 通知看门狗停止
	stopDog context.CancelFunc
	// 看门狗退出后关闭，Unlock 靠它等待看门狗真正结束
	dogDone chan struct{}

	// 保证解锁只执行一次，重复调用时返回第一次的结果
	unlockOnce sync.Once
	unlockErr  error
}

// TryLock 尝试加锁一次，成功后自动启动看门狗
func TryLock(ctx context.Context, client redis.UniversalClient, key string, ttl time.Duration) (*Lock, error) {
	// ttl 为 0 时 SetNX 不会设置过期时间，进程宕机后锁永远不释放；
	// ttl 太小则来不及续期，所以这里直接拒绝
	if ttl < 100*time.Millisecond {
		return nil, errors.New("redislock: ttl must be at least 100ms")
	}

	l := &Lock{
		client: client,
		key:    key,
		// 每次加锁都生成新的 token (唯一标识)，而不是用进程 ID：
		// 同一进程里的多个协程也会抢同一把锁，用进程 ID 区分不开
		token:   uuid.NewString(),
		ttl:     ttl,
		dogDone: make(chan struct{}),
	}

	// 从发请求前开始计时，保证本地认为的过期时间不晚于 Redis
	start := time.Now()
	// NX：key 不存在才写入，保证只有一个人能抢到。
	// 写入和设置过期时间是同一条命令，避免写入后宕机、没来得及设过期而死锁
	ok, err := client.SetNX(ctx, key, l.token, ttl).Result()
	if err != nil {
		return nil, err
	}
	// key 已存在，说明锁在别人手里
	if !ok {
		return nil, ErrNotAcquired
	}

	// 给业务用的 ctx：调用方取消或锁丢失时都会取消，并能带上原因 ErrLockLost
	l.ctx, l.cancel = context.WithCancelCause(ctx)
	// 给看门狗用的 ctx：用 WithoutCancel 脱离调用方。
	// 调用方 ctx 取消时业务可能还在收尾，此时停止续期会让锁提前失效，
	// 所以看门狗只由 Unlock 或锁丢失来停止
	dogCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	l.stopDog = stop
	// 后台续期，不阻塞业务执行
	go l.watchDog(dogCtx, start.Add(ttl))
	return l, nil
}

// Context 返回业务应使用的 ctx，锁丢失时会被取消。
// 取消只是通知，不会强行终止业务，业务中的数据库、HTTP 调用需要传入它才能及时停下
func (l *Lock) Context() context.Context {
	return l.ctx
}

// watchDog 看门狗：定期把锁的过期时间重置为 ttl，直到解锁或锁丢失。
// expireAt 是本地估算的锁到期时间
func (l *Lock) watchDog(ctx context.Context, expireAt time.Time) {
	defer close(l.dogDone)

	// 独立的到期定时器：即使续期请求卡住，也能按时通知业务
	expiry := time.AfterFunc(time.Until(expireAt), func() { l.cancel(ErrLockLost) })
	defer expiry.Stop()

	// 每 ttl/3 续期一次：续期失败时还剩约 2/3 的 ttl 可以重试。
	// 间隔太长没有重试余地，太短则给 Redis 增加无谓压力
	interval := l.ttl / 3
	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		// 一直等到其中一件事发生：已经解锁，或者到了续期时间
		select {
		case <-ctx.Done():
			// Unlock 调用了 stopDog，看门狗退出
			return
		case <-timer.C:
			// 到续期时间了，继续往下执行续期
		}

		// 同样从发请求前开始计时，让本地估算的到期时间偏早而不是偏晚
		start := time.Now()
		n, err := renewScript.Run(ctx, l.client, []string{l.key}, l.token, l.ttl.Milliseconds()).Int64()
		switch {
		case ctx.Err() != nil:
			// 续期过程中业务已解锁，不需要再处理结果
			return
		case err == nil && n == 1:
			// 续期成功：更新到期时间，等下一个周期再续
			expireAt = start.Add(l.ttl)
			expiry.Reset(time.Until(expireAt))
			timer.Reset(interval)
		case err == nil, !time.Now().Before(expireAt):
			// 锁已不属于自己（返回 0），或一直续期失败直到过期：
			// 继续执行可能与别人冲突，通知业务停下
			l.cancel(ErrLockLost)
			return
		default:
			// 网络抖动等临时错误：锁还没到期，不能一次失败就放弃，加快重试
			timer.Reset(interval / 5)
		}
	}
}

// Unlock 停止看门狗并释放锁，可重复调用。
// 返回 ErrLockLost 表示解锁时锁已不属于自己，业务执行期间可能与别人重叠过
func (l *Lock) Unlock(ctx context.Context) error {
	l.unlockOnce.Do(func() {
		// 先停看门狗并等它退出，再删除 key，避免解锁时还有续期在执行，也避免协程泄漏
		l.stopDog()
		<-l.dogDone
		// 释放业务 ctx 占用的资源
		defer l.cancel(context.Canceled)

		n, err := unlockScript.Run(ctx, l.client, []string{l.key}, l.token).Int64()
		if err != nil {
			l.unlockErr = err
		} else if n == 0 {
			// 没有删除任何 key，说明锁早已过期或被别人抢走
			l.unlockErr = ErrLockLost
		}
	})
	return l.unlockErr
}

// Do 在 wait 时间内抢锁，抢到后执行 fn，结束后自动解锁。
// 推荐优先使用它：直接用 TryLock 时如果忘记 Unlock，看门狗会一直续期，锁永远不释放
func Do(ctx context.Context, client redis.UniversalClient, key string, ttl, wait time.Duration, fn func(ctx context.Context) error) (err error) {
	const retryInterval = 100 * time.Millisecond

	deadline := time.Now().Add(wait)
	var l *Lock
	for {
		l, err = TryLock(ctx, client, key, ttl)
		if err == nil {
			break
		}
		// 只有“锁被别人持有”才值得等待重试；Redis 报错或等待超时直接返回
		if !errors.Is(err, ErrNotAcquired) || !time.Now().Before(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}

	// 用 defer 保证 fn 返回错误或 panic 时也会解锁
	defer func() {
		// 业务 ctx 此时可能已取消，直接用它会导致解锁请求发不出去，
		// 所以换成独立的 ctx，并限制 3 秒避免一直卡住
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		err = errors.Join(err, l.Unlock(unlockCtx))
	}()
	// 传入 l.Context() 而不是原来的 ctx，锁丢失时业务才能收到通知
	return fn(l.Context())
}
