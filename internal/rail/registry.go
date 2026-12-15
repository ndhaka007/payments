package rail

import (
	"fmt"
	"sync"
)

// AdapterConfig holds generic parameters passed to a RailFactory to instantiate a RailAdapter.
type AdapterConfig struct {
	RailID   string
	RailType RailType
	Assets   []string
	Priority int
	Settings map[string]any
}

// AdapterFactory is the FACTORY PATTERN constructor signature for creating a RailAdapter.
type AdapterFactory func(cfg AdapterConfig) (RailAdapter, error)

// Registry is a thread-safe container holding all registered RailFactories and live RailAdapter instances.
type Registry struct {
	mu        sync.RWMutex
	factories map[RailType]AdapterFactory
	adapters  map[string]RailAdapter
}

var (
	globalOnce     sync.Once
	globalRegistry *Registry
)

// GlobalRegistry returns the process-wide SINGLETON Rail Registry.
func GlobalRegistry() *Registry {
	globalOnce.Do(func() {
		globalRegistry = NewRegistry()
	})
	return globalRegistry
}

// NewRegistry creates an isolated Registry (useful for parallel unit tests).
func NewRegistry() *Registry {
	return &Registry{
		factories: make(map[RailType]AdapterFactory),
		adapters:  make(map[string]RailAdapter),
	}
}

// RegisterFactory binds a RailType (e.g. BANK_API, STABLECOIN) to its Factory constructor.
func (r *Registry) RegisterFactory(railType RailType, factory AdapterFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.factories[railType] = factory
}

// BuildAndRegister uses the registered Factory to construct a RailAdapter and registers it by RailID.
func (r *Registry) BuildAndRegister(cfg AdapterConfig) (RailAdapter, error) {
	r.mu.RLock()
	factory, ok := r.factories[cfg.RailType]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("rail.Registry: no factory registered for rail type %q", cfg.RailType)
	}

	adapter, err := factory(cfg)
	if err != nil {
		return nil, fmt.Errorf("rail.Registry: build %q: %w", cfg.RailID, err)
	}

	r.Register(adapter)
	return adapter, nil
}

// Register adds a pre-built RailAdapter directly to the registry.
func (r *Registry) Register(adapter RailAdapter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.adapters[adapter.Capabilities().RailID] = adapter
}

// Get retrieves an adapter by its RailID.
func (r *Registry) Get(railID string) (RailAdapter, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.adapters[railID]
	return a, ok
}

// List returns all registered RailAdapters.
func (r *Registry) List() []RailAdapter {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]RailAdapter, 0, len(r.adapters))
	for _, a := range r.adapters {
		out = append(out, a)
	}
	return out
}
