package runtimehost

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/muxi-Infra/MAgent-server/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type noopProvider struct{}

func (noopProvider) ID() ai.ProviderID          { return "openai" }
func (noopProvider) Name() string               { return "NoopOpenAI" }
func (noopProvider) BaseURL() string            { return "" }
func (noopProvider) Headers() map[string]string { return nil }
func (noopProvider) ChatModels() []*ai.Model    { return nil }
func (noopProvider) Stream(_ *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	s, sink := ai.NewAssistantMessageEventStream()
	sink.Close()
	return s
}
func (noopProvider) StreamSimple(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
	return (noopProvider{}).Stream(m, c, o)
}

func TestLoadRepoProfilesAndDefaultModelBackfill(t *testing.T) {
	rootDir := filepath.Join("..", "..")
	cfgPath := filepath.Join(rootDir, "configs", "config.yaml")

	t.Setenv("OPENAI_API_KEY", "sk-secret-must-not-be-in-headers")
	t.Setenv("OPENAI_MODEL", "gpt-4o-mini-custom")

	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	cfg.Profiles.Dir = filepath.Join(rootDir, "configs", "profiles")

	host, err := NewWithProvider(cfg, noopProvider{}, func(_ context.Context, _ ai.ProviderID) (string, error) {
		return cfg.OpenAI.APIKey(), nil
	})
	if err != nil {
		t.Fatalf("NewWithProvider: %v", err)
	}

	if host.DefaultProfile() != "assistant" {
		t.Fatalf("DefaultProfile = %q, want assistant", host.DefaultProfile())
	}
	summaries := host.ProfileSummaries()
	if len(summaries) != 1 {
		t.Fatalf("ProfileSummaries len = %d, want 1", len(summaries))
	}
	if summaries[0].Model != "gpt-4o-mini-custom" {
		t.Fatalf("backfilled model = %q, want gpt-4o-mini-custom", summaries[0].Model)
	}
	if summaries[0].DisplayName != "AI 助手" {
		t.Fatalf("display_name = %q, want AI 助手", summaries[0].DisplayName)
	}
	if len(summaries[0].SuggestedPrompts) == 0 {
		t.Fatalf("expected suggested_prompts from assistant.yaml")
	}
}
