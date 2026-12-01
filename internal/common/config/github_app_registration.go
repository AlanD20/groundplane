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
	return nil
}
