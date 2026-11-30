package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestManagedGitRegistryRequiresExactPrivateAddress(t *testing.T) {
	for _, test := range []struct {
		address string
		valid   bool
	}{
		{"10.10.0.1:5000", true},
		{"172.31.255.254:5000", true},
		{"192.168.1.5:5000", true},
		{"100.64.0.1:5000", true},
		{"100.127.255.254:5000", true},
		{"100.128.0.1:5000", false},
		{"100.63.255.254:5000", false},
		{"192.0.2.1:5000", false},
		{"127.0.0.1:5000", false},
		{"169.254.10.5:5000", false},
		{"0.0.0.0:5000", false},
		{"[::]:5000", false},
		{"[fc00::1]:5000", false},
		{"[::ffff:10.10.0.1]:5000", false},
		{"registry.internal:5000", false},
		{"10.10.0.1:5001", false},
		{"10.10.0.1:05000", false},
	} {
		t.Run(test.address, func(t *testing.T) {
			address, err := (ManagedGitRegistryConfig{Listen: test.address}).ListenAddress()
			if (err == nil) != test.valid || (test.valid && address.String() != test.address) {
				t.Fatalf("listen address = %v, %v, want valid = %v", address, err, test.valid)
			}
		})
	}
}

func TestManagedGitRegistryValidationFencesOtherListeners(t *testing.T) {
	for _, test := range []struct {
		name   string
		edit   func(*ControllerConfig, *ManagedGitRegistryConfig, *RemoteAgentBootstrapConfig)
		reject bool
	}{
		{"separate addresses can share the registry port", func(c *ControllerConfig, _ *ManagedGitRegistryConfig, b *RemoteAgentBootstrapConfig) {
			b.Listen = "10.10.0.2:5000"
			c.Listen.HTTP = []string{"127.0.0.1:5000", "10.10.0.2:5000"}
		}, false},
		{"missing Remote Agent", func(c *ControllerConfig, _ *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.RemoteAgent = nil
		}, true},
		{"operator HTTP", func(c *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.Listen.HTTP = append(c.Listen.HTTP, r.Listen)
		}, true},
		{"wildcard HTTP", func(c *ControllerConfig, _ *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.Listen.HTTP = append(c.Listen.HTTP, "0.0.0.0:5000")
		}, true},
		{"internal HTTP port", func(c *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.Listen.InternalHTTP = r.Listen
		}, true},
		{"native registry bridge", func(c *ControllerConfig, _ *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.Listen.InternalHTTP = "10.10.0.1:8080"
		}, true},
		{"Runner HTTP", func(c *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.Listen.ScopedRunnerHTTP = r.Listen
		}, true},
		{"Runner registry", func(c *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.Listen.ScopedRunnerRegistry = r.Listen
		}, true},
		{"webhook", func(c *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.Listen.GitHubWebhooks = r.Listen
		}, true},
		{"remote TLS IPv4-mapped address", func(c *ControllerConfig, _ *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			c.RemoteAgent.Listen = "[::ffff:10.10.0.1]:5000"
		}, true},
		{"bootstrap TLS", func(_ *ControllerConfig, r *ManagedGitRegistryConfig, b *RemoteAgentBootstrapConfig) {
			b.Listen = r.Listen
		}, true},
		{"certificate aliases the private key path", func(_ *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			r.Certificate = r.PrivateKey
		}, true},
		{"relative certificate path", func(_ *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			r.Certificate = "registry.pem"
		}, true},
		{"unclean key path", func(_ *ControllerConfig, r *ManagedGitRegistryConfig, _ *RemoteAgentBootstrapConfig) {
			r.PrivateKey = "/etc/groundplane/other/../registry-key.pem"
		}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			controller := managedGitTestController()
			registry := ManagedGitRegistryConfig{
				Listen: "10.10.0.1:5000", Certificate: "/etc/groundplane/registry.pem",
				PrivateKey: "/etc/groundplane/registry-key.pem",
			}
			bootstrap := &RemoteAgentBootstrapConfig{Listen: "10.10.0.4:9443"}
			test.edit(&controller, &registry, bootstrap)
			if err := registry.ValidateFor(controller, bootstrap); (err != nil) != test.reject {
				t.Fatalf("listener validation = %v, want rejected = %v", err, test.reject)
			}
		})
	}
}

func TestManagedGitRegistryCompanionIsOptionalAndProtected(t *testing.T) {
	const document = "listen: 10.10.0.1:5000\ncertificate: /etc/groundplane/registry.pem\n" +
		"private_key: /etc/groundplane/registry-key.pem\n"
	for _, test := range []struct {
		name     string
		document string
		mode     os.FileMode
		symlink  bool
		reject   bool
	}{
		{name: "omitted"},
		{name: "valid private file", document: document, mode: 0o600},
		{name: "group-readable file", document: document, mode: 0o640, reject: true},
		{name: "symlink to private file", document: document, mode: 0o600, symlink: true, reject: true},
		{name: "null document", document: "null\n", mode: 0o600, reject: true},
		{name: "unknown field", document: document + "unexpected: true\n", mode: 0o600, reject: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			primary := filepath.Join(t.TempDir(), "controller.yaml")
			companion := primary + ".managed-git-registry.yaml"
			if test.mode != 0 {
				destination := companion
				if test.symlink {
					destination = filepath.Join(filepath.Dir(primary), "private.yaml")
				}
				if err := os.WriteFile(destination, []byte(test.document), test.mode); err != nil {
					t.Fatal(err)
				}
				if test.symlink {
					if err := os.Symlink(destination, companion); err != nil {
						t.Fatal(err)
					}
				}
			}
			registry, err := LoadManagedGitRegistry(t.Context(), primary, managedGitTestController(), nil)
			if test.reject {
				if err == nil || registry != nil {
					t.Fatalf("accepted invalid companion: %v, %v", registry, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if test.mode == 0 && registry != nil || test.mode != 0 &&
				(registry == nil || registry.Listen != "10.10.0.1:5000") {
				t.Fatalf("unexpected companion result: %v", registry)
			}
		})
	}
}

func managedGitTestController() ControllerConfig {
	controller := DefaultControllerConfig()
	controller.RemoteAgent = &RemoteControllerTLSConfig{Listen: "10.10.0.1:8443"}
	return controller
}
