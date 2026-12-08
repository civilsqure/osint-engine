package plugin

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"osint-engine/internal/worker"
)

// Manager coordinates zero-downtime registration, replacement, and removal of external plugins.
type Manager struct {
	pool           *worker.Pool
	store          Store
	defaultTimeout time.Duration
	logger         *slog.Logger

	mu        sync.RWMutex
	manifests map[string]Manifest
}

func NewManager(pool *worker.Pool, store Store, defaultTimeout time.Duration, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		pool:           pool,
		store:          store,
		defaultTimeout: defaultTimeout,
		logger:         logger,
		manifests:      make(map[string]Manifest),
	}
}

// Restore reloads persisted plugins from the store into the worker pool on startup.
func (m *Manager) Restore(ctx context.Context) error {
	if m.store == nil {
		return nil
	}
	items, err := m.store.ListAll(ctx)
	if err != nil {
		return err
	}

	for _, manifest := range items {
		if err := manifest.Validate(); err != nil {
			m.logger.Warn("skipping invalid persisted plugin", "plugin", manifest.Name, "error", err)
			continue
		}
		mod := NewHTTPModule(manifest, m.defaultTimeout, m.logger)
		if err := m.pool.ReplaceModule(mod); err != nil {
			return err
		}
		m.mu.Lock()
		m.manifests[manifest.Name] = manifest
		m.mu.Unlock()
	}

	m.logger.Info("plugins restored from store", "count", len(items))
	return nil
}

// Install validates and registers (or atomically replaces) a plugin without stopping the engine.
// Returns true if an existing plugin with the same name was replaced.
func (m *Manager) Install(ctx context.Context, manifest Manifest) (bool, error) {
	if err := manifest.Validate(); err != nil {
		return false, err
	}
	if manifest.CreatedAt.IsZero() {
		manifest.CreatedAt = time.Now().UTC()
	}

	mod := NewHTTPModule(manifest, m.defaultTimeout, m.logger)
	if err := m.pool.ReplaceModule(mod); err != nil {
		_ = mod.Close()
		return false, err
	}

	if m.store != nil {
		if err := m.store.Save(ctx, manifest); err != nil {
			m.pool.UnregisterModule(manifest.Name)
			return false, err
		}
	}

	m.mu.Lock()
	_, replaced := m.manifests[manifest.Name]
	m.manifests[manifest.Name] = manifest
	m.mu.Unlock()

	m.logger.Info("plugin installed", "plugin", manifest.Name, "version", manifest.Version, "replaced", replaced)
	return replaced, nil
}

// Uninstall removes a plugin from the worker pool and persistent store without stopping the engine.
func (m *Manager) Uninstall(ctx context.Context, name string) (bool, error) {
	existedInPool := m.pool.UnregisterModule(name)

	var existedInStore bool
	if m.store != nil {
		var err error
		existedInStore, err = m.store.Delete(ctx, name)
		if err != nil {
			return false, err
		}
	}

	m.mu.Lock()
	_, existedInMap := m.manifests[name]
	delete(m.manifests, name)
	m.mu.Unlock()

	removed := existedInPool || existedInStore || existedInMap
	if removed {
		m.logger.Info("plugin uninstalled", "plugin", name)
	}
	return removed, nil
}

// List returns all currently registered plugin manifests sorted by name.
func (m *Manager) List() []Manifest {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]Manifest, 0, len(m.manifests))
	for _, item := range m.manifests {
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}
