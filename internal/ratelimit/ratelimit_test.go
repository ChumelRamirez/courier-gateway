package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestAllow(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	now := time.Unix(1000, 0)
	l := New(rdb, "test", 3, 10*time.Second)
	l.now = func() time.Time { return now }
	ctx := context.Background()

	for i := range 3 {
		if ok, _ := l.Allow(ctx, "ana"); !ok {
			t.Fatalf("call %d denied", i)
		}
	}
	if ok, _ := l.Allow(ctx, "ana"); ok {
		t.Fatal("4th call allowed")
	}
	if ok, _ := l.Allow(ctx, "bob"); !ok {
		t.Fatal("other key denied")
	}
	now = now.Add(10 * time.Second)
	if ok, _ := l.Allow(ctx, "ana"); !ok {
		t.Fatal("new window denied")
	}
}

func TestFailsOpen(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	mr.Close()
	ok, err := New(rdb, "test", 1, time.Second).Allow(context.Background(), "ana")
	if !ok || err == nil {
		t.Fatalf("want allowed with error, got %v %v", ok, err)
	}
}
