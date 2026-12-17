package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	chatv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/chat/v1"
	userv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/user/v1"
	"github.com/alicebob/miniredis/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ChumelRamirez/courier-gateway/internal/auth"
	"github.com/ChumelRamirez/courier-gateway/internal/ratelimit"
)

const secret = "0123456789abcdef0123456789abcdef"

type fakeUsers struct{ userv1.UserServiceClient }

func (fakeUsers) Login(_ context.Context, in *userv1.LoginRequest, _ ...grpc.CallOption) (*userv1.LoginResponse, error) {
	if in.Password != "right" {
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}
	return &userv1.LoginResponse{AccessToken: "tok", User: &userv1.User{Id: "ana", Username: "ana"}}, nil
}

func (fakeUsers) BatchGetUsers(_ context.Context, in *userv1.BatchGetUsersRequest, _ ...grpc.CallOption) (*userv1.BatchGetUsersResponse, error) {
	var out []*userv1.User
	for _, n := range in.Usernames {
		if n == "bob" {
			out = append(out, &userv1.User{Id: "bob-id", Username: "bob", Email: "bob@example.com"})
		}
	}
	for _, id := range in.Ids {
		out = append(out, &userv1.User{Id: id, Username: id, Email: id + "@example.com"})
	}
	return &userv1.BatchGetUsersResponse{Users: out}, nil
}

type fakeChat struct {
	chatv1.ChatServiceClient
	created *chatv1.CreateRoomRequest
}

func (f *fakeChat) CreateRoom(_ context.Context, in *chatv1.CreateRoomRequest, _ ...grpc.CallOption) (*chatv1.CreateRoomResponse, error) {
	f.created = in
	return &chatv1.CreateRoomResponse{Room: &chatv1.Room{Id: "r1", Name: in.Name, MemberIds: append([]string{in.CreatorId}, in.MemberIds...)}}, nil
}

func (f *fakeChat) ListMessages(_ context.Context, in *chatv1.ListMessagesRequest, _ ...grpc.CallOption) (*chatv1.ListMessagesResponse, error) {
	return nil, status.Error(codes.PermissionDenied, "not a member of this room")
}

func setup(t *testing.T) (http.Handler, *fakeChat, string) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	v, _ := auth.NewVerifier(secret, rdb)
	chat := &fakeChat{}
	a := &API{
		Users: fakeUsers{}, Chat: chat, Verifier: v,
		AuthLimiter: ratelimit.New(rdb, "auth", 3, time.Minute),
		Log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	mux := http.NewServeMux()
	a.Routes(mux)
	tok, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject: "ana", ID: "j1", Issuer: auth.Issuer, ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).SignedString([]byte(secret))
	return mux, chat, tok
}

func do(h http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req := httptest.NewRequest(method, path, &buf)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestLoginAndRateLimit(t *testing.T) {
	h, _, _ := setup(t)
	if rec := do(h, "POST", "/api/v1/auth/login", "", map[string]string{"login": "ana", "password": "right"}); rec.Code != 200 {
		t.Fatalf("login: %d %s", rec.Code, rec.Body)
	}
	if rec := do(h, "POST", "/api/v1/auth/login", "", map[string]string{"login": "ana", "password": "wrong"}); rec.Code != 401 {
		t.Fatalf("bad password: %d", rec.Code)
	}
	do(h, "POST", "/api/v1/auth/login", "", map[string]string{"login": "ana", "password": "wrong"})
	if rec := do(h, "POST", "/api/v1/auth/login", "", map[string]string{"login": "ana", "password": "right"}); rec.Code != 429 {
		t.Fatalf("4th attempt: %d, want 429", rec.Code)
	}
	if rec := do(h, "POST", "/api/v1/auth/login", "", map[string]any{"login": "ana", "extra": 1}); rec.Code != 400 && rec.Code != 429 {
		t.Fatalf("unknown field: %d", rec.Code)
	}
}

func TestAuthRequired(t *testing.T) {
	h, _, _ := setup(t)
	if rec := do(h, "GET", "/api/v1/rooms", "", nil); rec.Code != 401 {
		t.Fatalf("got %d", rec.Code)
	}
}

func TestCreateRoomResolvesUsernames(t *testing.T) {
	h, chat, tok := setup(t)
	rec := do(h, "POST", "/api/v1/rooms", tok, map[string]any{"name": "general", "members": []string{"bob"}})
	if rec.Code != 201 {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	if chat.created.CreatorId != "ana" || len(chat.created.MemberIds) != 1 || chat.created.MemberIds[0] != "bob-id" {
		t.Fatalf("forwarded %+v", chat.created)
	}
	var out struct {
		Room struct {
			MemberIDs []string `json:"member_ids"`
		} `json:"room"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	if len(out.Room.MemberIDs) != 2 {
		t.Fatalf("response uses snake_case fields: %s", rec.Body)
	}
	if rec := do(h, "POST", "/api/v1/rooms", tok, map[string]any{"name": "x", "members": []string{"ghost"}}); rec.Code != 400 {
		t.Fatalf("unknown member: %d", rec.Code)
	}
}

func TestErrorMappingAndLogout(t *testing.T) {
	h, _, tok := setup(t)
	if rec := do(h, "GET", "/api/v1/rooms/r1/messages", tok, nil); rec.Code != 403 {
		t.Fatalf("got %d", rec.Code)
	}
	if rec := do(h, "GET", "/api/v1/users?ids=bob", tok, nil); bytes.Contains(rec.Body.Bytes(), []byte("@example.com")) {
		t.Fatalf("other users' emails leaked: %s", rec.Body)
	}
	if rec := do(h, "POST", "/api/v1/auth/logout", tok, nil); rec.Code != 204 {
		t.Fatalf("logout: %d", rec.Code)
	}
	if rec := do(h, "GET", "/api/v1/rooms/r1/messages", tok, nil); rec.Code != 401 {
		t.Fatalf("token still valid after logout: %d", rec.Code)
	}
}
