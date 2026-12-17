// Package ratelimit is a fixed-window rate limiter in Redis, shared by all
// gateway replicas.
package ratelimit

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type Limiter struct {
	rdb    redis.UniversalClient
	name   string
	limit  int64
	window time.Duration
	now    func() time.Time
}

// New allows limit events per window for each key.
func New(rdb redis.UniversalClient, name string, limit int64, window time.Duration) *Limiter {
	return &Limiter{rdb: rdb, name: name, limit: limit, window: window, now: time.Now}
}

// Allow records one event for key and reports whether it is within the
// limit. On Redis errors it fails open, so an outage degrades protection
// rather than taking chat down.
func (l *Limiter) Allow(ctx context.Context, key string) (bool, error) {
	bucket := l.now().UnixNano() / int64(l.window)
	k := "courier:rl:" + l.name + ":" + key + ":" + strconv.FormatInt(bucket, 10)
	pipe := l.rdb.TxPipeline()
	incr := pipe.Incr(ctx, k)
	pipe.Expire(ctx, k, l.window+time.Second)
	if _, err := pipe.Exec(ctx); err != nil {
		return true, err
	}
	return incr.Val() <= l.limit, nil
}
