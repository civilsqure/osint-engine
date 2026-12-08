package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"
)

type pluginRequest struct {
	Plugin  string          `json:"plugin"`
	Version string          `json:"version"`
	Payload json.RawMessage `json:"payload"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	addr, ok := os.LookupEnv("PLUGIN_ADDR")
	if !ok || strings.TrimSpace(addr) == "" {
		logger.Error("PLUGIN_ADDR environment variable is required (e.g. PLUGIN_ADDR=:9090)")
		os.Exit(1)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /execute", func(w http.ResponseWriter, r *http.Request) {
		var req pluginRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid json"})
			return
		}

		logger.Info("sample plugin received job",
			"plugin", req.Plugin,
			"version", req.Version,
			"payload", string(req.Payload),
		)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"plugin":      req.Plugin,
			"processedAt": time.Now().UTC(),
		})
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.Info("sample-http-plugin listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("plugin server failed", "error", err)
		os.Exit(1)
	}
}
