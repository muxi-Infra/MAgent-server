package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/gin-gonic/gin"
	"github.com/muxi-Infra/MAgent-server/internal/chat"
	"github.com/muxi-Infra/MAgent-server/internal/config"
	"github.com/muxi-Infra/MAgent-server/internal/httpapi"
	"github.com/muxi-Infra/MAgent-server/internal/runtimehost"
	"github.com/muxi-Infra/MAgent-server/internal/sessionmgr"
	"github.com/muxi-Infra/MAgent-server/internal/store"
)

func main() {
	configPath := flag.String("config", "configs/config.yaml", "path to YAML config file")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	host, err := runtimehost.New(cfg)
	if err != nil {
		logger.Error("failed to initialize runtime host", "error", err)
		os.Exit(1)
	}

	metaPath := filepath.Join(cfg.Session.DataDir, "meta.json")
	metaStore, err := store.NewFileMetaStore(metaPath)
	if err != nil {
		logger.Error("failed to initialize meta store", "path", metaPath, "error", err)
		os.Exit(1)
	}

	mgr, err := sessionmgr.New(host, metaStore, cfg.Session)
	if err != nil {
		logger.Error("failed to initialize session manager", "error", err)
		os.Exit(1)
	}

	if os.Getenv("GIN_MODE") == "" {
		gin.SetMode(gin.ReleaseMode)
	}
	chatSvc := chat.NewService(host, mgr, metaStore, cfg.Session)
	router := httpapi.NewRouter(cfg, chatSvc)

	srv := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           router,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
		// WriteTimeout MUST be 0 so long-lived SSE streams are never severed by net/http.
		WriteTimeout: 0,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("MAgent-server starting",
			"addr", cfg.Server.Addr,
			"profiles", host.ProfileNames(),
			"model", cfg.OpenAI.Model(),
			"data_dir", cfg.Session.DataDir,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("received shutdown signal", "signal", sig.String())
	case err := <-errCh:
		if err != nil {
			logger.Error("http server stopped unexpectedly", "error", err)
			_ = mgr.Shutdown(context.Background())
			os.Exit(1)
		}
		return
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server graceful shutdown error", "error", err)
	}
	if err := mgr.Shutdown(shutdownCtx); err != nil {
		logger.Error("session manager shutdown error", "error", err)
	}
	logger.Info("MAgent-server stopped cleanly")
}
