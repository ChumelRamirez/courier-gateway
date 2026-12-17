// Command gateway runs the Courier API gateway: REST + WebSocket at the
// edge, gRPC to the services behind it.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	chatv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/chat/v1"
	notificationsv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/notifications/v1"
	userv1 "github.com/ChumelRamirez/courier-proto/gen/go/courier/user/v1"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ChumelRamirez/courier-gateway/internal/api"
	"github.com/ChumelRamirez/courier-gateway/internal/auth"
	"github.com/ChumelRamirez/courier-gateway/internal/platform"
	"github.com/ChumelRamirez/courier-gateway/internal/ratelimit"
	"github.com/ChumelRamirez/courier-gateway/internal/ws"
	"github.com/ChumelRamirez/courier-gateway/web"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, append(platform.DialOptions(), grpc.WithTransportCredentials(insecure.NewCredentials()))...)
}

func run() error {
	log := platform.NewLogger("gateway")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := platform.InitTracing(ctx, "courier-gateway")
	if err != nil {
		return err
	}
	defer func() { _ = shutdownTracing(context.Background()) }()

	opts, err := redis.ParseURL(platform.Env("REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		return err
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	_ = redisotel.InstrumentTracing(rdb)
	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		return err
	}

	verifier, err := auth.NewVerifier(os.Getenv("JWT_SECRET"), rdb)
	if err != nil {
		return err
	}

	userConn, err := dial(platform.Env("USER_ADDR", "localhost:50051"))
	if err != nil {
		return err
	}
	defer userConn.Close()
	chatConn, err := dial(platform.Env("CHAT_ADDR", "localhost:50052"))
	if err != nil {
		return err
	}
	defer chatConn.Close()
	notifConn, err := dial(platform.Env("NOTIFICATIONS_ADDR", "localhost:50053"))
	if err != nil {
		return err
	}
	defer notifConn.Close()
	chat := chatv1.NewChatServiceClient(chatConn)

	hub := ws.NewHub(ctx, rdb, log)
	go hub.Run(ctx)

	mux := http.NewServeMux()
	(&api.API{
		Users:         userv1.NewUserServiceClient(userConn),
		Chat:          chat,
		Notifications: notificationsv1.NewNotificationServiceClient(notifConn),
		Verifier:      verifier,
		AuthLimiter:   ratelimit.New(rdb, "auth", 20, time.Minute),
		Log:           log,
	}).Routes(mux)
	mux.Handle("GET /ws", &ws.Handler{
		Hub:            hub,
		Verifier:       verifier,
		Chat:           chat,
		SendLimiter:    ratelimit.New(rdb, "send", 20, 10*time.Second),
		OriginPatterns: strings.Split(platform.Env("WS_ORIGIN_PATTERNS", "localhost:*,127.0.0.1:*"), ","),
		Log:            log,
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := rdb.Ping(r.Context()).Err(); err != nil {
			http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle("GET /", web.Handler())

	srv := &http.Server{
		Addr:              platform.Env("HTTP_ADDR", ":8080"),
		Handler:           otelhttp.NewHandler(withLogging(log, mux), "gateway", otelhttp.WithFilter(notProbe)),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	log.Info("http server listening", "addr", srv.Addr)

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down", "open_sockets", hub.Connections())
	hub.CloseAll()
	shutdownCtx, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func notProbe(r *http.Request) bool { return r.URL.Path != "/healthz" && r.URL.Path != "/readyz" }

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) { s.status = code; s.ResponseWriter.WriteHeader(code) }

// Unwrap lets http.ResponseController (used by the WebSocket upgrade)
// reach the underlying writer.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func withLogging(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Info("http", "method", r.Method, "path", r.URL.Path, "status", rec.status, "duration_ms", time.Since(start).Milliseconds())
	})
}
