package modules

import (
	"context"
	"encoding/json"
	"log/slog"
)

// EchoModule logs incoming payloads for pipeline health verification.
type EchoModule struct {
	logger *slog.Logger
}

func NewEchoModule(logger *slog.Logger) *EchoModule {
	if logger == nil {
		logger = slog.Default()
	}
	return &EchoModule{logger: logger}
}

func (m *EchoModule) Name() string {
	return "echo"
}

func (m *EchoModule) Execute(_ context.Context, payload json.RawMessage) error {
	m.logger.Info("echo module executed", "payload", string(payload))
	return nil
}
