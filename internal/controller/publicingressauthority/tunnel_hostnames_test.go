package publicingressauthority

import (
	"testing"

	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestHostPublicIngressRejectsTunnelFirstOwnership(t *testing.T) {
	selected := map[string]struct{}{"app.example.test": {}}
	unknown := storage.TunnelHostnameAuthority{Enabled: true}
	if err := checkTunnelHostnames(unknown, selected); err == nil {
		t.Fatal("accepted Host publication while an enabled Tunnel's provider ownership was unknown")
	}

	exact := []string{"app.example.test"}
	if err := checkTunnelHostnames(
		storage.TunnelHostnameAuthority{Enabled: true, Hostnames: &exact},
		selected,
	); err == nil {
		t.Fatal("accepted Host publication for a Tunnel-owned exact hostname")
	}

	nonoverlap := []string{"other.example.test"}
	if err := checkTunnelHostnames(
		storage.TunnelHostnameAuthority{Enabled: true, Hostnames: &nonoverlap},
		selected,
	); err != nil {
		t.Fatalf("rejected a distinct exact hostname: %v", err)
	}
	none := []string{}
	if err := checkTunnelHostnames(
		storage.TunnelHostnameAuthority{Enabled: true, Hostnames: &none},
		selected,
	); err != nil {
		t.Fatalf("explicit empty Tunnel ownership was treated as unknown: %v", err)
	}
}
