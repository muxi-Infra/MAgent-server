package sessionmgr

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent-server/internal/auth"
	"github.com/muxi-Infra/MAgent-server/internal/config"
	"github.com/muxi-Infra/MAgent-server/internal/runtimehost"
	"github.com/muxi-Infra/MAgent-server/internal/store"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

type stubProvider struct{}

func (stubProvider) ID() ai.ProviderID          { return "openai" }
func (stubProvider) Name() string               { return "Stub" }
func (stubProvider) BaseURL() string            { return "" }
func (stubProvider) Headers() map[string]string { return nil }
func (stubProvider) ChatModels() []*ai.Model    { return nil }
func (stubProvider) Stream(_ *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	s, sink := ai.NewAssistantMessageEventStream()
	sink.Close()
	return s
}
func (stubProvider) StreamSimple(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
	return (stubProvider{}).Stream(m, c, o)
}

func TestManagerIdleReapAndMaxActiveEviction(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	cfg := config.Default()
	cfg.Session.DataDir = dataDir
	cfg.Session.IdleTTL = 40 * time.Millisecond
	cfg.Session.ReapInterval = 15 * time.Millisecond
	cfg.Session.MaxActive = 2

	host, err := runtimehost.NewWithOptions(runtimehost.Options{
		Config:   cfg,
		Provider: stubProvider{},
		Profiles: []runtime.AgentProfile{
			{
				Name:         "assistant",
				Provider:     "openai",
				Model:        "gpt-4o-mini",
				SystemPrompt: "test",
			},
		},
	})
	if err != nil {
		t.Fatalf("NewWithOptions: %v", err)
	}

	meta, err := store.NewFileMetaStore(filepath.Join(dataDir, "meta.json"))
	if err != nil {
		t.Fatalf("NewFileMetaStore: %v", err)
	}

	mgr, err := New(host, meta, cfg.Session)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = mgr.Shutdown(ctx) }()

	id := auth.Identity{Channel: "web", UserID: "alice"}

	// Create 3 conversations with max_active=2; releasing each makes earlier ones evictable.
	l1, err := mgr.Create(ctx, id, "assistant", "one")
	if err != nil {
		t.Fatalf("Create 1: %v", err)
	}
	id1 := l1.Meta().ID
	l1.Release()

	l2, err := mgr.Create(ctx, id, "assistant", "two")
	if err != nil {
		t.Fatalf("Create 2: %v", err)
	}
	l2.Release()

	l3, err := mgr.Create(ctx, id, "assistant", "three")
	if err != nil {
		t.Fatalf("Create 3: %v", err)
	}
	l3.Release()

	mgr.mu.RLock()
	activeCount := len(mgr.sessions)
	mgr.mu.RUnlock()
	if activeCount > 2 {
		t.Fatalf("expected max_active eviction to cap active sessions <= 2, got %d", activeCount)
	}

	// Wait for idle TTL reaper to evict all idle sessions from memory.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mgr.mu.RLock()
		n := len(mgr.sessions)
		mgr.mu.RUnlock()
		if n == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mgr.mu.RLock()
	remaining := len(mgr.sessions)
	mgr.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("expected all idle sessions reaped, %d remaining", remaining)
	}

	// Re-acquiring an evicted session transparently reloads it from disk.
	reloaded, err := mgr.Acquire(ctx, id, id1)
	if err != nil {
		t.Fatalf("Acquire evicted session: %v", err)
	}
	reloaded.Release()
}
