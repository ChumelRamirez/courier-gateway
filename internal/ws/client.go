package ws

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	chatv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/chat/v1"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ChumelRamirez/courier-gateway/internal/auth"
	"github.com/ChumelRamirez/courier-gateway/internal/ratelimit"
)

const (
	sendBuffer   = 64
	writeTimeout = 10 * time.Second
	maxFrame     = 16 << 10
)

// Inbound is a frame from the browser.
type Inbound struct {
	Type        string `json:"type"` // "send" | "ping"
	RoomID      string `json:"room_id,omitempty"`
	Body        string `json:"body,omitempty"`
	ClientMsgID string `json:"client_msg_id,omitempty"`
}

// Outbound frames are {"type": ..., ...}. "message" and "notification"
// frames come straight from Redis; the rest are built here.
type outbound struct {
	Type        string          `json:"type"`
	ClientMsgID string          `json:"client_msg_id,omitempty"`
	Data        json.RawMessage `json:"data,omitempty"`
	Error       string          `json:"error,omitempty"`
}

type client struct {
	id     string
	userID string
	conn   *websocket.Conn
	send   chan []byte
	cancel context.CancelFunc
}

// enqueue never blocks the hub: a client that can't keep up is dropped
// and will reload history when it reconnects.
func (c *client) enqueue(b []byte) {
	select {
	case c.send <- b:
	default:
		c.conn.Close(websocket.StatusPolicyViolation, "too slow")
		c.cancel()
	}
}

func (c *client) shutdown() {
	c.conn.Close(websocket.StatusGoingAway, "server shutting down")
	c.cancel()
}

// Handler upgrades authenticated requests to WebSockets.
type Handler struct {
	Hub            *Hub
	Verifier       *auth.Verifier
	Chat           chatv1.ChatServiceClient
	SendLimiter    *ratelimit.Limiter
	OriginPatterns []string
	Log            *slog.Logger
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, err := h.Verifier.Verify(r.Context(), auth.TokenFromRequest(r))
	if err != nil {
		http.Error(w, "unauthenticated", http.StatusUnauthorized)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: h.OriginPatterns})
	if err != nil {
		return // Accept already wrote the response
	}
	conn.SetReadLimit(maxFrame)

	// The socket outlives the HTTP request context.
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	defer cancel()
	c := &client{id: newID(), userID: id.UserID, conn: conn, send: make(chan []byte, sendBuffer), cancel: cancel}
	if err := h.Hub.register(ctx, c); err != nil {
		h.Log.Error("registering socket failed", "err", err)
		conn.Close(websocket.StatusInternalError, "unavailable")
		return
	}
	defer h.Hub.unregister(context.WithoutCancel(ctx), c)
	h.Log.Info("socket opened", "user_id", id.UserID, "conn_id", c.id)

	go h.writeLoop(ctx, c)
	go h.heartbeat(ctx, c, id)
	h.readLoop(ctx, c, id)
	conn.Close(websocket.StatusNormalClosure, "")
	h.Log.Info("socket closed", "user_id", id.UserID, "conn_id", c.id)
}

func (h *Handler) readLoop(ctx context.Context, c *client, id *auth.Identity) {
	for {
		var in Inbound
		if err := wsjson.Read(ctx, c.conn, &in); err != nil {
			return
		}
		switch in.Type {
		case "ping":
			h.reply(c, outbound{Type: "pong"})
		case "send":
			h.handleSend(ctx, c, id, in)
		default:
			h.reply(c, outbound{Type: "error", Error: "unknown frame type"})
		}
	}
}

func (h *Handler) handleSend(ctx context.Context, c *client, id *auth.Identity, in Inbound) {
	if ok, err := h.SendLimiter.Allow(ctx, id.UserID); err != nil {
		h.Log.Warn("rate limiter unavailable", "err", err)
	} else if !ok {
		h.reply(c, outbound{Type: "error", ClientMsgID: in.ClientMsgID, Error: "rate limited"})
		return
	}
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := h.Chat.SendMessage(rctx, &chatv1.SendMessageRequest{
		RoomId: in.RoomID, SenderId: id.UserID, Body: in.Body, ClientMsgId: in.ClientMsgID,
	})
	if err != nil {
		h.reply(c, outbound{Type: "error", ClientMsgID: in.ClientMsgID, Error: status.Convert(err).Message()})
		return
	}
	data, _ := protojson.MarshalOptions{UseProtoNames: true}.Marshal(resp.Message)
	h.reply(c, outbound{Type: "ack", ClientMsgID: in.ClientMsgID, Data: data})
}

func (h *Handler) reply(c *client, o outbound) {
	b, _ := json.Marshal(o)
	c.enqueue(b)
}

func (h *Handler) writeLoop(ctx context.Context, c *client) {
	ping := time.NewTicker(30 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case b := <-c.send:
			wctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err := c.conn.Write(wctx, websocket.MessageText, b)
			cancel()
			if err != nil {
				c.cancel()
				return
			}
		case <-ping.C:
			pctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err := c.conn.Ping(pctx)
			cancel()
			if err != nil {
				c.cancel()
				return
			}
		}
	}
}

// heartbeat refreshes presence and closes the socket when the token expires.
func (h *Handler) heartbeat(ctx context.Context, c *client, id *auth.Identity) {
	t := time.NewTicker(presenceHeartbeat)
	defer t.Stop()
	expiry := time.NewTimer(time.Until(id.Expires))
	defer expiry.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-expiry.C:
			c.conn.Close(websocket.StatusPolicyViolation, "token expired")
			c.cancel()
			return
		case <-t.C:
			if err := h.Hub.touchPresence(ctx, c); err != nil && !errors.Is(err, context.Canceled) {
				h.Log.Warn("presence heartbeat failed", "err", err)
			}
		}
	}
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
