package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"osint-engine/internal/queue"
)

var (
	ErrInvalidModuleName = errors.New("module name must not be empty")
	ErrNilModule         = errors.New("module must not be nil")
	ErrModuleExists      = errors.New("module already registered")
	ErrUnknownModule     = errors.New("module not registered")
)

// Module defines a pluggable unit of work executable by the worker pool.
type Module interface {
	Name() string
	Execute(ctx context.Context, payload json.RawMessage) error
}

type moduleFunc struct {
	name string
	fn   func(ctx context.Context, payload json.RawMessage) error
}

// NewModuleFunc wraps a plain function as a Module.
func NewModuleFunc(name string, fn func(ctx context.Context, payload json.RawMessage) error) Module {
	return &moduleFunc{name: name, fn: fn}
}

func (m *moduleFunc) Name() string {
	return m.name
}

func (m *moduleFunc) Execute(ctx context.Context, payload json.RawMessage) error {
	return m.fn(ctx, payload)
}

// Dispatcher maintains a thread-safe registry of executable modules.
type Dispatcher struct {
	mu      sync.RWMutex
	modules map[string]Module
}

func NewDispatcher() *Dispatcher {
	return &Dispatcher{
		modules: make(map[string]Module),
	}
}

// Register adds a module to the dispatcher.
func (d *Dispatcher) Register(m Module) error {
	if m == nil {
		return ErrNilModule
	}
	name := strings.TrimSpace(m.Name())
	if name == "" {
		return ErrInvalidModuleName
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.modules[name]; exists {
		return fmt.Errorf("%w: %s", ErrModuleExists, name)
	}
	d.modules[name] = m
	return nil
}

// Unregister removes a module by name and closes it if it implements io.Closer.
func (d *Dispatcher) Unregister(name string) bool {
	d.mu.Lock()
	mod, exists := d.modules[name]
	if !exists {
		d.mu.Unlock()
		return false
	}
	delete(d.modules, name)
	d.mu.Unlock()

	if closer, ok := mod.(io.Closer); ok {
		_ = closer.Close()
	}
	return true
}

// Replace atomically registers or replaces a module by name without stopping the pool.
func (d *Dispatcher) Replace(m Module) error {
	if m == nil {
		return ErrNilModule
	}
	name := strings.TrimSpace(m.Name())
	if name == "" {
		return ErrInvalidModuleName
	}

	d.mu.Lock()
	prev := d.modules[name]
	d.modules[name] = m
	d.mu.Unlock()

	if closer, ok := prev.(io.Closer); ok && prev != m {
		_ = closer.Close()
	}
	return nil
}

// Has reports whether a module is currently registered.
func (d *Dispatcher) Has(name string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()

	_, exists := d.modules[name]
	return exists
}

// List returns the sorted names of all currently registered modules.
func (d *Dispatcher) List() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()

	names := make([]string, 0, len(d.modules))
	for name := range d.modules {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Dispatch routes a job to its registered module.
func (d *Dispatcher) Dispatch(ctx context.Context, job queue.Job) error {
	d.mu.RLock()
	mod, exists := d.modules[job.Type]
	d.mu.RUnlock()

	if !exists {
		return fmt.Errorf("%w: %s", ErrUnknownModule, job.Type)
	}
	return mod.Execute(ctx, job.Payload)
}
