package core

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Factory functions construct a connector or transform from raw JSON config.
// Using json.RawMessage lets each plugin define its own config struct without
// the core package knowing anything about it.
type (
	SourceFactory    func(raw json.RawMessage) (Source, error)
	SinkFactory      func(raw json.RawMessage) (Sink, error)
	TransformFactory func(raw json.RawMessage) (Transform, error)
)

// Registry maps config type names (e.g. "kafka", "sqs", "stdin") to factories.
type Registry struct {
	mu         sync.RWMutex
	sources    map[string]SourceFactory
	sinks      map[string]SinkFactory
	transforms map[string]TransformFactory
}

// NewRegistry returns an empty Registry ready for plugin registration.
func NewRegistry() *Registry {
	return &Registry{
		sources:    make(map[string]SourceFactory),
		sinks:      make(map[string]SinkFactory),
		transforms: make(map[string]TransformFactory),
	}
}

func (r *Registry) RegisterSource(name string, f SourceFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sources[name] = f
}

func (r *Registry) RegisterSink(name string, f SinkFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sinks[name] = f
}

func (r *Registry) RegisterTransform(name string, f TransformFactory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.transforms[name] = f
}

func (r *Registry) NewSource(cfg ComponentConfig) (Source, error) {
	r.mu.RLock()
	factory, ok := r.sources[cfg.Type]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown source type %q", cfg.Type)
	}
	return factory(cfg.Config)
}

func (r *Registry) NewSink(cfg ComponentConfig) (Sink, error) {
	r.mu.RLock()
	factory, ok := r.sinks[cfg.Type]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown sink type %q", cfg.Type)
	}
	return factory(cfg.Config)
}

func (r *Registry) NewTransform(cfg ComponentConfig) (Transform, error) {
	r.mu.RLock()
	factory, ok := r.transforms[cfg.Type]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown transform type %q", cfg.Type)
	}
	return factory(cfg.Config)
}
