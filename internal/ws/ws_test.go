package ws

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	chatv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/chat/v1"
	"github.com/alicebob/miniredis/v2"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"github.com/ChumelRamirez/courier-gateway/internal/auth"
	"github.com/ChumelRamirez/courier-gateway/internal/ratelimit"
)

const secret = "0123456789abcdef0123456789abcdef"

type fakeChat struct {
	chatv1.ChatServiceClient
}

func (fakeChat) SendMessage(_ context.Context, in *chatv1.SendMessageRequest, _ ...grpc.CallOption) (*chatv1.SendMessageResponse, error) {
	return &chatv1.SendMessageResponse{Message: &chatv1.Message{Id: "m1", RoomId: in.RoomId, SenderId: in.SenderId, Body: in.Body, ClientMsgId: in.ClientMsgId}}, nil
}

func token(t *testing.T, uid string) string {
	t.Helper()
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject: uid, ID: "jti-" + uid, Issuer: auth.Issuer, ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).SignedString([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestSocketFlow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	verifier, _ := auth.NewVerifier(secret, rdb)

	hub := NewHub(ctx, rdb, log)
	go hub.Run(ctx)
	srv := httptest.NewServer(&Handler{
		Hub: hub, Verifier: verifier, Chat: fakeChat{}, Log: log,
		SendLimiter: ratelimit.New(rdb, "send", 2, time.Minute),
	})
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/?token="

	// No token: rejected before upgrade.
	if _, _, err := websocket.Dial(ctx, url+"bad", nil); err == nil {
		t.Fatal("dial with bad token succeeded")
	}

	// Two sockets for the same user both get live events.
	a1, _, err := websocket.Dial(ctx, url+token(t, "ana"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a1.CloseNow()
	a2, _, err := websocket.Dial(ctx, url+token(t, "ana"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a2.CloseNow()

	waitFor(t, func() bool { return hub.Connections() == 2 })
	// One presence field per open socket.
	waitFor(t, func() bool { f, _ := mr.HKeys(presenceKey("ana")); return len(f) == 2 })

	mr.Publish(userChannel("ana"), `{"type":"message","data":{"id":"m9"}}`)
	for _, c := range []*websocket.Conn{a1, a2} {
		var f map[string]any
		if err := wsjson.Read(ctx, c, &f); err != nil {
			t.Fatal(err)
		}
		if f["type"] != "message" {
			t.Fatalf("got %v", f)
		}
	}

	// Send → ack, then the rate limit (2 per minute) kicks in.
	for i, want := range []string{"ack", "ack", "error"} {
		if err := wsjson.Write(ctx, a1, Inbound{Type: "send", RoomID: "r1", Body: "hi", ClientMsgID: "c"}); err != nil {
			t.Fatal(err)
		}
		var f struct {
			Type  string          `json:"type"`
			Data  json.RawMessage `json:"data"`
			Error string          `json:"error"`
		}
		if err := wsjson.Read(ctx, a1, &f); err != nil {
			t.Fatal(err)
		}
		if f.Type != want {
			t.Fatalf("send %d: got %s (%s), want %s", i, f.Type, f.Error, want)
		}
	}

	// Closing both sockets clears presence and the subscription.
	a1.Close(websocket.StatusNormalClosure, "")
	a2.Close(websocket.StatusNormalClosure, "")
	waitFor(t, func() bool { return hub.Connections() == 0 })
	waitFor(t, func() bool { return !mr.Exists(presenceKey("ana")) })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}
