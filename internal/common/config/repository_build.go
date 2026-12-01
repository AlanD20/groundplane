package config

import (
	"context"
	"os"
)

// RepositoryBuildConfig is a local host capability. The separate companion
// keeps predecessor Controller configuration readable during activation.
type RepositoryBuildConfig struct {
	User         string   `yaml:"user"`
	StateRoot    string   `yaml:"state_root"`
	StagingRoot  string   `yaml:"staging_root"`
	Buildctl     string   `yaml:"buildctl"`
	Buildkitd    string   `yaml:"buildkitd"`
	BPFTool      string   `yaml:"bpftool"`
	Resolver     string   `yaml:"resolver"`
	Denied       []string `yaml:"denied_networks,omitempty"`
	CPUPercent   int64    `yaml:"cpu_percent"`
	MemoryBytes  int64    `yaml:"memory_bytes"`
	StorageBytes int64    `yaml:"storage_bytes"`
	OutputBytes  int64    `yaml:"output_bytes"`
}

func (c *ControllerConfig) loadRepositoryBuildCompanion(ctx context.Context, path string) error {
	var companion RepositoryBuildConfig
	loaded, err := loadCompanion(ctx, path, "repository-build", &companion, os.Open)
	if err != nil {
		return err
	}
	if loaded {
		c.RepositoryBuild = &companion
	}
	return nil
}
