// Package api is the gateway's REST API. Handlers authenticate the caller,
// translate JSON to gRPC calls on the backend services and map gRPC status
// codes back to HTTP.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"

	chatv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/chat/v1"
	notificationsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/notifications/v1"
	userv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/user/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/ChumelRamirez/courier-gateway/internal/auth"
	"github.com/ChumelRamirez/courier-gateway/internal/ratelimit"
)

const maxBody = 64 << 10

// API holds the backend clients.
type API struct {
	Users         userv1.UserServiceClient
	Chat          chatv1.ChatServiceClient
	Notifications notificationsv1.NotificationServiceClient
	Verifier      *auth.Verifier
	AuthLimiter   *ratelimit.Limiter
	Log           *slog.Logger
}

// Routes registers the REST endpoints on mux.
func (a *API) Routes(mux *http.ServeMux) {
	authed := func(h http.HandlerFunc) http.Handler { return a.Verifier.Middleware(h) }

	mux.HandleFunc("POST /api/v1/auth/register", a.register)
	mux.HandleFunc("POST /api/v1/auth/login", a.login)
	mux.Handle("POST /api/v1/auth/logout", authed(a.logout))

	mux.Handle("GET /api/v1/me", authed(a.me))
	mux.Handle("GET /api/v1/users", authed(a.batchUsers))

	mux.Handle("GET /api/v1/rooms", authed(a.listRooms))
	mux.Handle("POST /api/v1/rooms", authed(a.createRoom))
	mux.Handle("POST /api/v1/rooms/{id}/join", authed(a.joinRoom))
	mux.Handle("GET /api/v1/rooms/{id}/messages", authed(a.listMessages))
	mux.Handle("POST /api/v1/rooms/{id}/messages", authed(a.sendMessage))

	mux.Handle("GET /api/v1/notifications", authed(a.listNotifications))
	mux.Handle("GET /api/v1/notifications/unread-count", authed(a.unreadCount))
	mux.Handle("POST /api/v1/notifications/read", authed(a.markRead))
}

// --- auth ---

func (a *API) register(w http.ResponseWriter, r *http.Request) {
	if !a.allowAuth(w, r) {
		return
	}
	var in struct {
		Username    string `json:"username"`
		Email       string `json:"email"`
		Password    string `json:"password"`
		DisplayName string `json:"display_name"`
	}
	if !decode(w, r, &in) {
		return
	}
	resp, err := a.Users.Register(r.Context(), &userv1.RegisterRequest{
		Username: in.Username, Email: in.Email, Password: in.Password, DisplayName: in.DisplayName,
	})
	a.respond(w, http.StatusCreated, resp, err)
}

func (a *API) login(w http.ResponseWriter, r *http.Request) {
	if !a.allowAuth(w, r) {
		return
	}
	var in struct {
		Login    string `json:"login"`
		Password string `json:"password"`
	}
	if !decode(w, r, &in) {
		return
	}
	resp, err := a.Users.Login(r.Context(), &userv1.LoginRequest{Login: in.Login, Password: in.Password})
	a.respond(w, http.StatusOK, resp, err)
}

func (a *API) logout(w http.ResponseWriter, r *http.Request) {
	if err := a.Verifier.Revoke(r.Context(), auth.FromContext(r.Context())); err != nil {
		writeError(w, http.StatusServiceUnavailable, "could not revoke token")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// allowAuth limits register/login attempts per client IP.
func (a *API) allowAuth(w http.ResponseWriter, r *http.Request) bool {
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		ip = r.RemoteAddr
	}
	ok, err := a.AuthLimiter.Allow(r.Context(), ip)
	if err != nil {
		a.Log.Warn("rate limiter unavailable", "err", err)
	}
	if !ok {
		w.Header().Set("Retry-After", "60")
		writeError(w, http.StatusTooManyRequests, "too many attempts, try again in a minute")
	}
	return ok
}

// --- users ---

func (a *API) me(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Users.GetUser(r.Context(), &userv1.GetUserRequest{Id: auth.FromContext(r.Context()).UserID})
	a.respond(w, http.StatusOK, resp, err)
}

// batchUsers resolves ?ids=a,b,c so clients can show names for senders.
func (a *API) batchUsers(w http.ResponseWriter, r *http.Request) {
	ids := splitCSV(r.URL.Query().Get("ids"))
	names := splitCSV(r.URL.Query().Get("usernames"))
	resp, err := a.Users.BatchGetUsers(r.Context(), &userv1.BatchGetUsersRequest{Ids: ids, Usernames: names})
	if err == nil {
		for _, u := range resp.Users {
			u.Email = "" // only expose your own email
		}
	}
	a.respond(w, http.StatusOK, resp, err)
}

// --- rooms and messages ---

func (a *API) listRooms(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Chat.ListRooms(r.Context(), &chatv1.ListRoomsRequest{
		UserId:        auth.FromContext(r.Context()).UserID,
		IncludePublic: r.URL.Query().Get("include_public") == "true",
	})
	a.respond(w, http.StatusOK, resp, err)
}

func (a *API) createRoom(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name      string   `json:"name"`
		Members   []string `json:"members"` // usernames
		IsPrivate bool     `json:"is_private"`
	}
	if !decode(w, r, &in) {
		return
	}
	var memberIDs []string
	if len(in.Members) > 0 {
		users, err := a.Users.BatchGetUsers(r.Context(), &userv1.BatchGetUsersRequest{Usernames: in.Members})
		if err != nil {
			a.respond(w, 0, nil, err)
			return
		}
		if len(users.Users) != len(dedupe(in.Members)) {
			writeError(w, http.StatusBadRequest, "one or more members do not exist")
			return
		}
		for _, u := range users.Users {
			memberIDs = append(memberIDs, u.Id)
		}
	}
	resp, err := a.Chat.CreateRoom(r.Context(), &chatv1.CreateRoomRequest{
		Name: in.Name, CreatorId: auth.FromContext(r.Context()).UserID, MemberIds: memberIDs, IsPrivate: in.IsPrivate,
	})
	a.respond(w, http.StatusCreated, resp, err)
}

func (a *API) joinRoom(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Chat.JoinRoom(r.Context(), &chatv1.JoinRoomRequest{
		RoomId: r.PathValue("id"), UserId: auth.FromContext(r.Context()).UserID,
	})
	a.respond(w, http.StatusOK, resp, err)
}

func (a *API) listMessages(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	resp, err := a.Chat.ListMessages(r.Context(), &chatv1.ListMessagesRequest{
		RoomId:   r.PathValue("id"),
		UserId:   auth.FromContext(r.Context()).UserID,
		BeforeId: r.URL.Query().Get("before"),
		Limit:    int32(min(max(limit, 0), 200)),
	})
	a.respond(w, http.StatusOK, resp, err)
}

// sendMessage is the REST alternative to the WebSocket "send" frame.
func (a *API) sendMessage(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Body        string `json:"body"`
		ClientMsgID string `json:"client_msg_id"`
	}
	if !decode(w, r, &in) {
		return
	}
	resp, err := a.Chat.SendMessage(r.Context(), &chatv1.SendMessageRequest{
		RoomId: r.PathValue("id"), SenderId: auth.FromContext(r.Context()).UserID, Body: in.Body, ClientMsgId: in.ClientMsgID,
	})
	a.respond(w, http.StatusCreated, resp, err)
}

// --- notifications ---

func (a *API) listNotifications(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	resp, err := a.Notifications.ListNotifications(r.Context(), &notificationsv1.ListNotificationsRequest{
		UserId:     auth.FromContext(r.Context()).UserID,
		UnreadOnly: r.URL.Query().Get("unread") == "true",
		Limit:      int32(min(max(limit, 0), 200)),
	})
	a.respond(w, http.StatusOK, resp, err)
}

func (a *API) unreadCount(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Notifications.UnreadCount(r.Context(), &notificationsv1.UnreadCountRequest{UserId: auth.FromContext(r.Context()).UserID})
	a.respond(w, http.StatusOK, resp, err)
}

func (a *API) markRead(w http.ResponseWriter, r *http.Request) {
	var in struct {
		IDs []string `json:"ids"`
		All bool     `json:"all"`
	}
	if !decode(w, r, &in) {
		return
	}
	resp, err := a.Notifications.MarkRead(r.Context(), &notificationsv1.MarkReadRequest{
		UserId: auth.FromContext(r.Context()).UserID, Ids: in.IDs, All: in.All,
	})
	a.respond(w, http.StatusOK, resp, err)
}

// --- helpers ---

var marshal = protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}

func (a *API) respond(w http.ResponseWriter, okStatus int, msg proto.Message, err error) {
	if err != nil {
		st := status.Convert(err)
		code := httpStatus(st.Code())
		if code >= 500 {
			a.Log.Error("backend call failed", "code", st.Code().String(), "msg", st.Message())
		}
		msg := st.Message()
		if code >= 500 && st.Code() != codes.Unavailable {
			msg = http.StatusText(code) // don't leak internals
		}
		if msg == "" {
			msg = http.StatusText(code)
		}
		writeError(w, code, msg)
		return
	}
	b, err := marshal.Marshal(msg)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encoding response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(okStatus)
	_, _ = w.Write(b)
}

func httpStatus(c codes.Code) int {
	switch c {
	case codes.InvalidArgument, codes.OutOfRange, codes.FailedPrecondition:
		return http.StatusBadRequest
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists, codes.Aborted:
		return http.StatusConflict
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil && !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		s = strings.ToLower(strings.TrimSpace(s))
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
