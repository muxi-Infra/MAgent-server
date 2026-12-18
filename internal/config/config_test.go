package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfigAndDotEnv(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	yamlBody := `
server:
  addr: ":9090"
openai:
  default_model: "gpt-4o-mini"
  api: "openai-completions"
session:
  data_dir: "./custom-data"
  abort_on_disconnect: false
profiles:
  dir: "./profiles"
  default: "assistant"
`
	if err := os.WriteFile(cfgFile, []byte(yamlBody), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	envFile := filepath.Join(dir, ".env")
	if err := os.WriteFile(envFile, []byte("TEST_CFG_KEY=from_dotenv\nTEST_CFG_KEEP=from_dotenv\n"), 0o644); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	t.Setenv("TEST_CFG_KEEP", "from_process_env")
	t.Setenv("SERVER_ADDR", ":9191")
	LoadDotEnv(envFile)

	if got := os.Getenv("TEST_CFG_KEY"); got != "from_dotenv" {
		t.Fatalf("TEST_CFG_KEY = %q, want from_dotenv", got)
	}
	if got := os.Getenv("TEST_CFG_KEEP"); got != "from_process_env" {
		t.Fatalf("TEST_CFG_KEEP = %q, want from_process_env", got)
	}

	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Server.Addr != ":9191" {
		t.Fatalf("Server.Addr = %q, want :9191", cfg.Server.Addr)
	}
	if cfg.Session.DataDir != "./custom-data" {
		t.Fatalf("Session.DataDir = %q, want ./custom-data", cfg.Session.DataDir)
	}
	if cfg.Session.AbortOnDisconnect {
		t.Fatalf("AbortOnDisconnect = true, want false from YAML")
	}
}
