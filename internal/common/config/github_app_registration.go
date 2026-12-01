package config

import "context"

func (c *ControllerConfig) loadGitHubAppRegistrationCompanion(ctx context.Context, path string) error {
	var source struct {
		ConsoleOrigin string `yaml:"console_origin"`
	}
	if err := LoadCompanion(ctx, path, "github-app-registration", &source); err != nil {
		return err
	}
	c.GitHubAppRegistrationOrigin = source.ConsoleOrigin
	// Older Controllers strictly decode the primary registration companion.
	// Keeping the additional addresses separate lets that Controller resume
	// after a failed software activation.
	var alternatives struct {
		AdditionalConsoleOrigins []string `yaml:"additional_console_origins"`
	}
	if err := LoadCompanion(ctx, path, "github-app-registration-origins", &alternatives); err != nil {
		return err
	}
	c.GitHubAppRegistrationAdditionalOrigins = alternatives.AdditionalConsoleOrigins
	return nil
}
