package dedupe

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/thehvshah97/msgbridge/core"
)

const (
	defaultTTL        = 5 * time.Minute
	defaultMaxEntries = 10000
)

// Store tracks seen message keys within a TTL window.
// Custom backends (e.g., Redis) can implement this interface for distributed dedupe.
type Store interface {
	Seen(ctx context.Context, key string, ttl time.Duration) (bool, error)
}

// Config configures the deduplication transform.
type Config struct {
	TTL        core.Duration `json:"ttl,omitempty"`
	MaxEntries int           `json:"max_entries,omitempty"`
	// KeySource selects what identifies duplicates: "id" (default), "key",
	// "payload_hash", or "header:<name>".
	KeySource string `json:"key_source,omitempty"`
}

// Transform drops duplicate messages seen within TTL.
type Transform struct {
	store     Store
	ttl       time.Duration
	keySource string
}

// New constructs an in-memory TTL deduplication Transform from raw JSON config.
func New(raw json.RawMessage) (core.Transform, error) {
	var cfg Config
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("dedupe config: %w", err)
		}
	}
	if cfg.TTL < 0 {
		return nil, fmt.Errorf("dedupe config: ttl must be >= 0")
	}
	if cfg.TTL == 0 {
		cfg.TTL = core.Duration(defaultTTL)
	}
	if cfg.MaxEntries < 0 {
		return nil, fmt.Errorf("dedupe config: max_entries must be >= 0")
	}
	if cfg.MaxEntries == 0 {
		cfg.MaxEntries = defaultMaxEntries
	}
	if cfg.KeySource == "" {
		cfg.KeySource = "id"
	}
	if err := validateKeySource(cfg.KeySource); err != nil {
		return nil, err
	}
	return NewWithStore(NewMemoryStore(cfg.MaxEntries), cfg.TTL.Duration(), cfg.KeySource), nil
}

// NewWithStore constructs a dedupe Transform backed by a custom Store.
func NewWithStore(store Store, ttl time.Duration, keySource string) *Transform {
	return &Transform{store: store, ttl: ttl, keySource: keySource}
}

func validateKeySource(ks string) error {
	switch ks {
	case "id", "key", "payload_hash":
		return nil
	default:
		if strings.HasPrefix(ks, "header:") && len(ks) > len("header:") {
			return nil
		}
		return fmt.Errorf("dedupe config: unsupported key_source %q (use id, key, payload_hash, or header:<name>)", ks)
	}
}

func (t *Transform) Apply(ctx context.Context, msg core.Message) ([]core.Message, error) {
	key := extractKey(t.keySource, msg)
	if key == "" {
		return []core.Message{msg}, nil
	}
	seen, err := t.store.Seen(ctx, key, t.ttl)
	if err != nil {
		return nil, fmt.Errorf("dedupe: %w", err)
	}
	if seen {
		return nil, nil
	}
	return []core.Message{msg}, nil
}

func extractKey(keySource string, msg core.Message) string {
	switch keySource {
	case "id":
		return msg.ID
	case "key":
		return msg.Key
	case "payload_hash":
		sum := sha256.Sum256(msg.Payload)
		return hex.EncodeToString(sum[:])
	default:
		return msg.Headers[strings.TrimPrefix(keySource, "header:")]
	}
}

type entry struct {
	key       string
	expiresAt time.Time
}

// MemoryStore is a bounded, thread-safe in-memory TTL store with oldest-first eviction.
type MemoryStore struct {
	mu      sync.Mutex
	maxSize int
	items   map[string]*list.Element
	order   *list.List
	now     func() time.Time
}

// NewMemoryStore creates a MemoryStore retaining at most maxSize keys.
func NewMemoryStore(maxSize int) *MemoryStore {
	if maxSize <= 0 {
		maxSize = defaultMaxEntries
	}
	return &MemoryStore{
		maxSize: maxSize,
		items:   make(map[string]*list.Element),
		order:   list.New(),
		now:     time.Now,
	}
}

func (m *MemoryStore) Seen(_ context.Context, key string, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	if el, ok := m.items[key]; ok {
		ent := el.Value.(*entry)
		if now.Before(ent.expiresAt) {
			return true, nil
		}
		m.order.Remove(el)
		delete(m.items, key)
	}

	// Evict expired or oldest entries when at capacity.
	for len(m.items) >= m.maxSize {
		front := m.order.Front()
		if front == nil {
			break
		}
		ent := front.Value.(*entry)
		m.order.Remove(front)
		delete(m.items, ent.key)
	}

	el := m.order.PushBack(&entry{key: key, expiresAt: now.Add(ttl)})
	m.items[key] = el
	return false, nil
}
