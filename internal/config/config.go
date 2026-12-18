package config

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"go.yaml.in/yaml/v4"
)

// Version is the server version reported by /api/v1/healthz.
const Version = "0.1.0"

// Config holds all runtime configuration for MAgent-server.
type Config struct {
	Server   ServerConfig   `yaml:"server"`
	Auth     AuthConfig     `yaml:"auth"`
	OpenAI   OpenAIConfig   `yaml:"openai"`
	Session  SessionConfig  `yaml:"session"`
	Profiles ProfilesConfig `yaml:"profiles"`
}

// ServerConfig configures the HTTP listener and middleware.
type ServerConfig struct {
	Addr              string        `yaml:"addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
	CORSAllowOrigins  []string      `yaml:"cors_allow_origins"`
}

// AuthConfig configures multi-channel authentication.
type AuthConfig struct {
	Mode            string `yaml:"mode"`
	DefaultDevUser  string `yaml:"default_dev_user"`
	IsolateChannels bool   `yaml:"isolate_channels"`
}

// OpenAIConfig configures the OpenAI / OpenAI-compatible model endpoint.
type OpenAIConfig struct {
	APIKeyEnv    string `yaml:"api_key_env"`
	BaseURLEnv   string `yaml:"base_url_env"`
	ModelEnv     string `yaml:"model_env"`
	DefaultModel string `yaml:"default_model"`
	API          string `yaml:"api"`
	MaxTokens    int    `yaml:"max_tokens"`

	// Explicit overrides (populated via env or tests; never serialized to YAML).
	BaseURLOverride string `yaml:"-"`
	ModelOverride   string `yaml:"-"`
}

// SessionConfig configures session storage, eviction, concurrency, and streaming.
type SessionConfig struct {
	DataDir           string        `yaml:"data_dir"`
	IdleTTL           time.Duration `yaml:"idle_ttl"`
	ReapInterval      time.Duration `yaml:"reap_interval"`
	MaxActive         int           `yaml:"max_active"`
	MaxConcurrentRuns int           `yaml:"max_concurrent_runs"`
	MaxInputChars     int           `yaml:"max_input_chars"`
	AbortOnDisconnect bool          `yaml:"abort_on_disconnect"`
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
}

// ProfilesConfig configures profile loading and default selection.
type ProfilesConfig struct {
	Dir     string `yaml:"dir"`
	Default string `yaml:"default"`
}

// Default returns a Config populated with safe M1 defaults.
func Default() Config {
	return Config{
		Server: ServerConfig{
			Addr:              ":8080",
			ReadHeaderTimeout: 10 * time.Second,
			ShutdownTimeout:   15 * time.Second,
			CORSAllowOrigins:  []string{"http://localhost:3000", "http://127.0.0.1:3000"},
		},
		Auth: AuthConfig{
			Mode:            "dev_header",
			DefaultDevUser:  "dev-user",
			IsolateChannels: false,
		},
		OpenAI: OpenAIConfig{
			APIKeyEnv:    "OPENAI_API_KEY",
			BaseURLEnv:   "OPENAI_BASE_URL",
			ModelEnv:     "OPENAI_MODEL",
			DefaultModel: "gpt-4o-mini",
			API:          string(ai.APIOpenAICompletions),
			MaxTokens:    4096,
		},
		Session: SessionConfig{
			DataDir:           "./data",
			IdleTTL:           15 * time.Minute,
			ReapInterval:      1 * time.Minute,
			MaxActive:         500,
			MaxConcurrentRuns: 2,
			MaxInputChars:     32000,
			AbortOnDisconnect: true,
			HeartbeatInterval: 15 * time.Second,
		},
		Profiles: ProfilesConfig{
			Dir:     "./configs/profiles",
			Default: "assistant",
		},
	}
}

// Load reads .env (if present), loads the YAML configuration file (if provided),
// applies environment variable overrides, and validates the final configuration.
func Load(configPath string) (Config, error) {
	LoadDotEnv()

	cfg := Default()
	if strings.TrimSpace(configPath) != "" {
		raw, err := os.ReadFile(configPath)
		if err != nil {
			return Config{}, fmt.Errorf("config: read %q: %w", configPath, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return Config{}, fmt.Errorf("config: parse %q: %w", configPath, err)
		}
	}

	applyEnvOverrides(&cfg)

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// APIKey reads the OpenAI API key dynamically from the configured environment variable.
func (c OpenAIConfig) APIKey() string {
	keyEnv := strings.TrimSpace(c.APIKeyEnv)
	if keyEnv == "" {
		keyEnv = "OPENAI_API_KEY"
	}
	return strings.TrimSpace(os.Getenv(keyEnv))
}

// BaseURL resolves the OpenAI base URL from explicit override or environment variable.
func (c OpenAIConfig) BaseURL() string {
	if v := strings.TrimSpace(c.BaseURLOverride); v != "" {
		return v
	}
	envName := strings.TrimSpace(c.BaseURLEnv)
	if envName == "" {
		envName = "OPENAI_BASE_URL"
	}
	return strings.TrimSpace(os.Getenv(envName))
}

// Model resolves the OpenAI model ID from explicit override, environment variable, or DefaultModel.
func (c OpenAIConfig) Model() string {
	if v := strings.TrimSpace(c.ModelOverride); v != "" {
		return v
	}
	envName := strings.TrimSpace(c.ModelEnv)
	if envName == "" {
		envName = "OPENAI_MODEL"
	}
	if v := strings.TrimSpace(os.Getenv(envName)); v != "" {
		return v
	}
	return strings.TrimSpace(c.DefaultModel)
}

// ResolveAPI returns the validated ai.API enum for the configured OpenAI protocol.
func (c OpenAIConfig) ResolveAPI() (ai.API, error) {
	switch strings.TrimSpace(c.API) {
	case "", string(ai.APIOpenAICompletions):
		return ai.APIOpenAICompletions, nil
	case string(ai.APIOpenAIResponses):
		return ai.APIOpenAIResponses, nil
	default:
		return "", fmt.Errorf("config: unsupported openai.api %q (expected %q or %q)",
			c.API, ai.APIOpenAICompletions, ai.APIOpenAIResponses)
	}
}

// Validate checks that all required configuration fields are valid.
func (c Config) Validate() error {
	if strings.TrimSpace(c.Server.Addr) == "" {
		return errors.New("config: server.addr is required")
	}
	if c.Server.ReadHeaderTimeout < 0 {
		return errors.New("config: server.read_header_timeout must be non-negative")
	}
	if c.Server.ShutdownTimeout <= 0 {
		return errors.New("config: server.shutdown_timeout must be positive")
	}
	switch strings.TrimSpace(c.Auth.Mode) {
	case "dev_header":
	default:
		return fmt.Errorf("config: unsupported auth.mode %q (M1 supports \"dev_header\")", c.Auth.Mode)
	}
	if _, err := c.OpenAI.ResolveAPI(); err != nil {
		return err
	}
	if c.OpenAI.Model() == "" {
		return errors.New("config: openai.default_model (or OPENAI_MODEL) is required")
	}
	if c.OpenAI.MaxTokens < 0 {
		return errors.New("config: openai.max_tokens must be non-negative")
	}
	if strings.TrimSpace(c.Session.DataDir) == "" {
		return errors.New("config: session.data_dir is required")
	}
	if c.Session.IdleTTL <= 0 {
		return errors.New("config: session.idle_ttl must be positive")
	}
	if c.Session.ReapInterval <= 0 {
		return errors.New("config: session.reap_interval must be positive")
	}
	if c.Session.MaxActive <= 0 {
		return errors.New("config: session.max_active must be positive")
	}
	if c.Session.MaxConcurrentRuns <= 0 {
		return errors.New("config: session.max_concurrent_runs must be positive")
	}
	if c.Session.MaxInputChars <= 0 {
		return errors.New("config: session.max_input_chars must be positive")
	}
	if c.Session.HeartbeatInterval <= 0 {
		return errors.New("config: session.heartbeat_interval must be positive")
	}
	if strings.TrimSpace(c.Profiles.Dir) == "" {
		return errors.New("config: profiles.dir is required")
	}
	if strings.TrimSpace(c.Profiles.Default) == "" {
		return errors.New("config: profiles.default is required")
	}
	return nil
}

func applyEnvOverrides(cfg *Config) {
	if v := strings.TrimSpace(os.Getenv("SERVER_ADDR")); v != "" {
		cfg.Server.Addr = v
	}
	if v := strings.TrimSpace(os.Getenv("CORS_ALLOW_ORIGINS")); v != "" {
		parts := strings.Split(v, ",")
		origins := make([]string, 0, len(parts))
		for _, p := range parts {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				origins = append(origins, trimmed)
			}
		}
		if len(origins) > 0 {
			cfg.Server.CORSAllowOrigins = origins
		}
	}
	if v := strings.TrimSpace(os.Getenv("AUTH_MODE")); v != "" {
		cfg.Auth.Mode = v
	}
	if v := strings.TrimSpace(os.Getenv("DEFAULT_DEV_USER")); v != "" {
		cfg.Auth.DefaultDevUser = v
	}
	if v := strings.TrimSpace(os.Getenv("DATA_DIR")); v != "" {
		cfg.Session.DataDir = v
	}
	if v := strings.TrimSpace(os.Getenv("PROFILES_DIR")); v != "" {
		cfg.Profiles.Dir = v
	}
	if v := strings.TrimSpace(os.Getenv("DEFAULT_PROFILE")); v != "" {
		cfg.Profiles.Default = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENAI_API")); v != "" {
		cfg.OpenAI.API = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENAI_MAX_TOKENS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.OpenAI.MaxTokens = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("ABORT_ON_DISCONNECT")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.Session.AbortOnDisconnect = b
		}
	}
}

// LoadDotEnv searches from the current working directory upward for a .env file
// and sets any key-value pairs not already present in the process environment.
func LoadDotEnv(explicitPaths ...string) {
	var envPath string
	for _, p := range explicitPaths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			envPath = p
			break
		}
	}
	if envPath == "" {
		dir, err := os.Getwd()
		if err != nil {
			return
		}
		for {
			candidate := filepath.Join(dir, ".env")
			if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
				envPath = candidate
				break
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				return
			}
			dir = parent
		}
	}

	f, err := os.Open(envPath)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		val = strings.TrimSpace(val)
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		} else if idx := strings.Index(val, " #"); idx >= 0 {
			val = strings.TrimSpace(val[:idx])
		}
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
}
