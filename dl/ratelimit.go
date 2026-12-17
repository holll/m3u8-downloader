package dl

import (
	"io"
	"sync"
	"time"
)

// RateLimiter 是一个可动态调整的全局限速器，按字节数在多个下载任务之间共享。
// 限速通过串行化调度下一次可读取时间来平滑流量；limit 为 0 表示不限速。
type RateLimiter struct {
	mu    sync.Mutex
	limit int64 // 字节/秒
	next  time.Time
}

// NewRateLimiter 创建一个默认不限速的限速器。
func NewRateLimiter() *RateLimiter {
	return &RateLimiter{}
}

// SetLimit 更新限速值（字节/秒）。小于等于 0 表示取消限速。
func (l *RateLimiter) SetLimit(bytesPerSecond int64) {
	if l == nil {
		return
	}
	if bytesPerSecond < 0 {
		bytesPerSecond = 0
	}
	l.mu.Lock()
	l.limit = bytesPerSecond
	l.next = time.Time{}
	l.mu.Unlock()
}

// Limit 返回当前限速值（字节/秒）。
func (l *RateLimiter) Limit() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

// Wait 为已经读取的 n 字节计费。它假定调用方会立即返回数据，因此调用方
// 必须在 Read 返回给上层之前完成等待，才能对下载速度形成背压。
func (l *RateLimiter) Wait(n int64) {
	if l == nil || n <= 0 {
		return
	}
	l.mu.Lock()
	limit := l.limit
	if limit <= 0 {
		l.mu.Unlock()
		return
	}
	now := time.Now()
	if l.next.Before(now) {
		l.next = now
	}
	// 用 float 计算纳秒，避免 n/limit 的整数截断；单次 Read 通常很小。
	l.next = l.next.Add(time.Duration(float64(n) * float64(time.Second) / float64(limit)))
	wait := time.Until(l.next)
	l.mu.Unlock()

	if wait > 0 {
		time.Sleep(wait)
	}
}

// rateLimitedReader 包装响应体，在每次成功读取后按字节计费。
type rateLimitedReader struct {
	r       io.Reader
	limiter *RateLimiter
}

func (r *rateLimitedReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.limiter.Wait(int64(n))
	}
	return n, err
}
