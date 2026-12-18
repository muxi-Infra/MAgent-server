package tools

import "github.com/muxi-Infra/MAgent/pkg/agent"

// BuildDefault returns the default tool set registered in the MAgent Runtime.
// M1 keeps this empty (extension point for Phase 2 business tools).
func BuildDefault() []agent.Tool {
	return nil
}
