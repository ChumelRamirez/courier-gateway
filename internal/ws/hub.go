// Package ws serves the real-time WebSocket API.
//
// Each gateway replica holds one Redis pub/sub connection. When a user's
// first socket connects to this replica, the hub subscribes to
// "courier:user:<id>"; when their last socket closes, it unsubscribes.
// Messages from the chat and notifications services arrive on that channel
// and are forwarded to every socket the user has open here.
package ws

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	presenceTTL       = 60 * time.Second
	presenceHeartbeat = 20 * time.Second
)

func userChannel(id string) string { return "courier:user:" + id }
func presenceKey(id string) string { return "courier:presence:" + id }

// Hub routes Redis messages to local connections and tracks presence.
type Hub struct {
	rdb    redis.UniversalClient
	pubsub *redis.PubSub
	log    *slog.Logger

	mu    sync.Mutex
	conns map[string]map[*client]struct{} // user id -> sockets

	// subMu serialises register/unregister so a user's channel can't be
	// unsubscribed by a closing socket while a new one is subscribing.
	subMu sync.Mutex
}

func NewHub(ctx context.Context, rdb redis.UniversalClient, log *slog.Logger) *Hub {
	h := &Hub{rdb: rdb, pubsub: rdb.Subscribe(ctx), log: log, conns: map[string]map[*client]struct{}{}}
	return h
}

// Run dispatches pub/sub messages until ctx ends.
func (h *Hub) Run(ctx context.Context) {
	ch := h.pubsub.Channel(redis.WithChannelSize(1024))
	for {
		select {
		case <-ctx.Done():
			_ = h.pubsub.Close()
			return
		case m, ok := <-ch:
			if !ok {
				return
			}
			h.dispatch(m.Channel, []byte(m.Payload))
		}
	}
}

func (h *Hub) dispatch(channel string, payload []byte) {
	if !json.Valid(payload) {
		h.log.Warn("dropping non-JSON pub/sub payload", "channel", channel)
		return
	}
	userID := channel[len("courier:user:"):]
	h.mu.Lock()
	targets := make([]*client, 0, len(h.conns[userID]))
	for c := range h.conns[userID] {
		targets = append(targets, c)
	}
	h.mu.Unlock()
	for _, c := range targets {
		c.enqueue(payload)
	}
}

func (h *Hub) register(ctx context.Context, c *client) error {
	h.subMu.Lock()
	defer h.subMu.Unlock()
	h.mu.Lock()
	first := len(h.conns[c.userID]) == 0
	if first {
		h.conns[c.userID] = map[*client]struct{}{}
	}
	h.conns[c.userID][c] = struct{}{}
	h.mu.Unlock()
	if first {
		if err := h.pubsub.Subscribe(ctx, userChannel(c.userID)); err != nil {
			h.mu.Lock()
			delete(h.conns, c.userID)
			h.mu.Unlock()
			return err
		}
	}
	return h.touchPresence(ctx, c)
}

func (h *Hub) unregister(ctx context.Context, c *client) {
	h.subMu.Lock()
	defer h.subMu.Unlock()
	h.mu.Lock()
	delete(h.conns[c.userID], c)
	last := len(h.conns[c.userID]) == 0
	if last {
		delete(h.conns, c.userID)
	}
	h.mu.Unlock()
	if last {
		if err := h.pubsub.Unsubscribe(ctx, userChannel(c.userID)); err != nil {
			h.log.Warn("unsubscribe failed", "err", err)
		}
	}
	if err := h.rdb.HDel(ctx, presenceKey(c.userID), c.id).Err(); err != nil {
		h.log.Warn("clearing presence failed", "err", err)
	}
}

// touchPresence marks this socket as alive. The hash expires unless some
// socket of the user heartbeats, so a crashed replica can't leave users
// "online" forever.
func (h *Hub) touchPresence(ctx context.Context, c *client) error {
	pipe := h.rdb.TxPipeline()
	pipe.HSet(ctx, presenceKey(c.userID), c.id, time.Now().Unix())
	pipe.Expire(ctx, presenceKey(c.userID), presenceTTL)
	_, err := pipe.Exec(ctx)
	return err
}

// Connections returns how many sockets this replica holds.
func (h *Hub) Connections() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, cs := range h.conns {
		n += len(cs)
	}
	return n
}

// CloseAll tells every client the server is going away.
func (h *Hub) CloseAll() {
	h.mu.Lock()
	var all []*client
	for _, cs := range h.conns {
		for c := range cs {
			all = append(all, c)
		}
	}
	h.mu.Unlock()
	for _, c := range all {
		c.shutdown()
	}
}
