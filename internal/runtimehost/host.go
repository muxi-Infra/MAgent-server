package runtimehost

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/muxi-Infra/MAgent-server/internal/config"
	"github.com/muxi-Infra/MAgent-server/internal/tools"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"go.yaml.in/yaml/v4"
)

// ErrProfileNotFound is returned when a requested profile is not registered.
var ErrProfileNotFound = errors.New("runtimehost: profile not found")

// ProfileSummary is the public metadata exposed by GET /api/v1/profiles.
type ProfileSummary struct {
	Name             string   `json:"name"`
	DisplayName      string   `json:"display_name"`
	Description      string   `json:"description"`
	Model            string   `json:"model"`
	WelcomeMessage   string   `json:"welcome_message"`
	SuggestedPrompts []string `json:"suggested_prompts"`
}

// profileUIMeta parses optional presentation fields from profile YAML files.
type profileUIMeta struct {
	Name               string   `yaml:"name"`
	DisplayName        string   `yaml:"displayName"`
	DisplayNameSnake   string   `yaml:"display_name"`
	WelcomeMessage     string   `yaml:"welcomeMessage"`
	WelcomeMessageSnk  string   `yaml:"welcome_message"`
	SuggestedPrompts   []string `yaml:"suggestedPrompts"`
	SuggestedPromptSnk []string `yaml:"suggested_prompts"`
}

// Host owns the singleton MAgent *runtime.Runtime and loaded profile metadata.
type Host struct {
	rt             *runtime.Runtime
	defaultProfile string
	summaries      []ProfileSummary
	byName         map[string]ProfileSummary
}

// Options allows customizing Runtime assembly (e.g. injecting a fake ai.Provider in tests).
type Options struct {
	Config      config.Config
	Provider    ai.Provider
	GetAPIKey   func(ctx context.Context, provider ai.ProviderID) (string, error)
	Tools       []agent.Tool
	Profiles    []runtime.AgentProfile
	ProfileMeta map[string]ProfileSummary
}

// New constructs the production singleton Host using MAgent's built-in OpenAI provider.
func New(cfg config.Config) (*Host, error) {
	getAPIKey := func(_ context.Context, _ ai.ProviderID) (string, error) {
		key := cfg.OpenAI.APIKey()
		if key == "" {
			envName := strings.TrimSpace(cfg.OpenAI.APIKeyEnv)
			if envName == "" {
				envName = "OPENAI_API_KEY"
			}
			return "", fmt.Errorf("missing %s environment variable", envName)
		}
		return key, nil
	}
	return NewWithProvider(cfg, openai.New(), getAPIKey)
}

// NewWithProvider constructs a Host using a custom ai.Provider and API key resolver.
// Ideal for deterministic end-to-end tests without network calls or real API keys.
func NewWithProvider(
	cfg config.Config,
	provider ai.Provider,
	getAPIKey func(ctx context.Context, provider ai.ProviderID) (string, error),
) (*Host, error) {
	return NewWithOptions(Options{
		Config:    cfg,
		Provider:  provider,
		GetAPIKey: getAPIKey,
		Tools:     tools.BuildDefault(),
	})
}

// NewWithOptions constructs a Host with full control over provider, profiles, and tools.
func NewWithOptions(opts Options) (*Host, error) {
	if opts.Provider == nil {
		return nil, errors.New("runtimehost: provider is required")
	}

	cfg := opts.Config
	api, err := cfg.OpenAI.ResolveAPI()
	if err != nil {
		return nil, err
	}

	providerID := opts.Provider.ID()
	if providerID == "" {
		providerID = "openai"
	}
	defaultModelID := ai.ModelID(cfg.OpenAI.Model())
	if defaultModelID == "" {
		return nil, errors.New("runtimehost: default model is required")
	}
	baseURL := cfg.OpenAI.BaseURL()

	// Load profiles from directory unless explicitly supplied in Options.
	profiles := slices.Clone(opts.Profiles)
	uiMeta := make(map[string]profileUIMeta)
	if len(profiles) == 0 {
		loaded, err := runtime.LoadProfilesFromDir(cfg.Profiles.Dir)
		if err != nil {
			return nil, fmt.Errorf("runtimehost: load profiles: %w", err)
		}
		profiles = loaded
		uiMeta = loadProfileUIMeta(cfg.Profiles.Dir)
	}
	if len(profiles) == 0 {
		return nil, fmt.Errorf("runtimehost: no profiles found in %q", cfg.Profiles.Dir)
	}

	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{opts.Provider},
	})

	// Explicitly register the default model. Never put API keys into Model.Headers.
	registerModel := func(pID ai.ProviderID, mID ai.ModelID, maxTokens int) error {
		if _, ok := models.ChatModel(pID, mID); ok {
			return nil
		}
		if maxTokens <= 0 {
			maxTokens = cfg.OpenAI.MaxTokens
		}
		if maxTokens <= 0 {
			maxTokens = 4096
		}
		return models.Register(&ai.Model{
			BaseModel: ai.BaseModel{
				ID:       mID,
				Name:     string(mID),
				API:      api,
				Provider: pID,
				BaseURL:  baseURL,
				Input:    []ai.Modality{ai.ModalityText},
			},
			MaxTokens: maxTokens,
			Reasoning: true,
		})
	}

	if err := registerModel(providerID, defaultModelID, cfg.OpenAI.MaxTokens); err != nil {
		return nil, fmt.Errorf("runtimehost: register default model: %w", err)
	}

	for i := range profiles {
		if strings.TrimSpace(string(profiles[i].Provider)) == "" {
			profiles[i].Provider = providerID
		}
		if strings.TrimSpace(string(profiles[i].Model)) == "" {
			profiles[i].Model = defaultModelID
		}
		if profiles[i].Provider == providerID {
			if err := registerModel(profiles[i].Provider, profiles[i].Model, profiles[i].MaxTokens); err != nil {
				return nil, fmt.Errorf("runtimehost: register model %s/%s: %w",
					profiles[i].Provider, profiles[i].Model, err)
			}
		}
	}

	rt, err := runtime.New(runtime.Config{
		Models:    models,
		Tools:     opts.Tools,
		Profiles:  profiles,
		GetAPIKey: opts.GetAPIKey,
	})
	if err != nil {
		return nil, fmt.Errorf("runtimehost: init runtime: %w", err)
	}

	defaultProfile := strings.TrimSpace(cfg.Profiles.Default)
	if defaultProfile == "" {
		defaultProfile = profiles[0].Name
	}
	if _, ok := rt.Profile(defaultProfile); !ok {
		return nil, fmt.Errorf("runtimehost: default profile %q not found", defaultProfile)
	}

	loadedProfiles := rt.Profiles()
	summaries := make([]ProfileSummary, 0, len(loadedProfiles))
	byName := make(map[string]ProfileSummary, len(loadedProfiles))
	for _, p := range loadedProfiles {
		summary := buildSummary(p, uiMeta[p.Name], opts.ProfileMeta[p.Name])
		summaries = append(summaries, summary)
		byName[p.Name] = summary
	}

	return &Host{
		rt:             rt,
		defaultProfile: defaultProfile,
		summaries:      summaries,
		byName:         byName,
	}, nil
}

func buildSummary(p *runtime.AgentProfile, meta profileUIMeta, override ProfileSummary) ProfileSummary {
	displayName := firstNonEmpty(override.DisplayName, meta.DisplayName, meta.DisplayNameSnake, p.Name)
	welcome := firstNonEmpty(override.WelcomeMessage, meta.WelcomeMessage, meta.WelcomeMessageSnk, "你好，有什么我可以帮你的？")
	suggested := override.SuggestedPrompts
	if len(suggested) == 0 {
		if len(meta.SuggestedPrompts) > 0 {
			suggested = meta.SuggestedPrompts
		} else if len(meta.SuggestedPromptSnk) > 0 {
			suggested = meta.SuggestedPromptSnk
		}
	}
	if suggested == nil {
		suggested = []string{}
	} else {
		suggested = slices.Clone(suggested)
	}
	description := firstNonEmpty(override.Description, p.Description)

	return ProfileSummary{
		Name:             p.Name,
		DisplayName:      displayName,
		Description:      description,
		Model:            string(p.Model),
		WelcomeMessage:   welcome,
		SuggestedPrompts: suggested,
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func loadProfileUIMeta(dir string) map[string]profileUIMeta {
	out := make(map[string]profileUIMeta)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var meta profileUIMeta
		if err := yaml.Unmarshal(raw, &meta); err != nil {
			continue
		}
		name := strings.TrimSpace(meta.Name)
		if name == "" {
			name = strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
		}
		out[name] = meta
	}
	return out
}

// Runtime returns the underlying singleton MAgent *runtime.Runtime.
func (h *Host) Runtime() *runtime.Runtime {
	return h.rt
}

// DefaultProfile returns the configured default profile name.
func (h *Host) DefaultProfile() string {
	return h.defaultProfile
}

// ProfileNames returns the ordered names of all loaded profiles.
func (h *Host) ProfileNames() []string {
	names := make([]string, 0, len(h.summaries))
	for _, s := range h.summaries {
		names = append(names, s.Name)
	}
	return names
}

// ProfileSummaries returns copies of all public profile summaries.
func (h *Host) ProfileSummaries() []ProfileSummary {
	out := make([]ProfileSummary, len(h.summaries))
	for i, s := range h.summaries {
		s.SuggestedPrompts = slices.Clone(s.SuggestedPrompts)
		out[i] = s
	}
	return out
}

// ResolveProfile validates a requested profile name (defaulting if empty).
func (h *Host) ResolveProfile(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return h.defaultProfile, nil
	}
	if _, ok := h.byName[name]; !ok {
		return "", fmt.Errorf("%w: %s", ErrProfileNotFound, name)
	}
	return name, nil
}
