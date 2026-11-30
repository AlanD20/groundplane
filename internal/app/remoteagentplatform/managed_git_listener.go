package remoteagentplatform

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"time"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/remotegitregistry"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/controller/remoteimage"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
	"github.com/AlanD20/groundplane/internal/infra/remotetls"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedGitListener constructs the optional private Docker read endpoint.
// The Controller listener supervisor owns binding and lifecycle.
func ManagedGitListener(cfg *config.ManagedGitRegistryConfig, remote *config.RemoteControllerTLSConfig,
	hosts *remotehost.Service, fetch *remoteimage.Service, probes *remotegitregistry.Probes,
) (*handlers.RunnerListener, error) {
	if cfg == nil {
		return nil, nil
	}
	if remote == nil || hosts == nil || fetch == nil || probes == nil {
		return nil, errs.New(errs.KindInternal, "managed Git registry requires remote enrollment and Fetch")
	}
	address, err := cfg.ListenAddress()
	if err != nil {
		return nil, err
	}
	certificate, err := remotetls.KeyPair(cfg.Certificate, cfg.PrivateKey)
	if err != nil {
		return nil, err
	}
	if !validManagedGitLeaf(certificate.Leaf, time.Now()) {
		return nil, errs.New(errs.KindValidationFailed,
			"managed Git registry requires a current server certificate for registry.groundplane.internal")
	}
	authority, err := remotegitregistry.NewAuthority(hosts, fetch.AuthorizeStartedGitFetch, probes)
	if err != nil {
		return nil, err
	}
	return &handlers.RunnerListener{
		Address: address.String(),
		Handler: remotegitregistry.New(authority.Authorize, managedGitBackend{}),
		TLS: &tls.Config{
			MinVersion:             tls.VersionTLS13,
			ClientAuth:             tls.RequireAndVerifyClientCert,
			ClientCAs:              hosts.ClientRoots(),
			Certificates:           []tls.Certificate{certificate},
			SessionTicketsDisabled: true,
		},
	}, nil
}

func validManagedGitLeaf(leaf *x509.Certificate, now time.Time) bool {
	if leaf == nil || leaf.IsCA || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) ||
		(leaf.KeyUsage != 0 && leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0) ||
		len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth ||
		len(leaf.UnknownExtKeyUsage) != 0 || leaf.VerifyHostname(imagefetch.RegistryHostname) != nil {
		return false
	}
	sanOID := asn1.ObjectIdentifier{2, 5, 29, 17}
	for _, extension := range leaf.Extensions {
		if !extension.Id.Equal(sanOID) {
			continue
		}
		var names []asn1.RawValue
		remainder, err := asn1.Unmarshal(extension.Value, &names)
		return err == nil && len(remainder) == 0 && len(names) == 1 &&
			names[0].Class == asn1.ClassContextSpecific && names[0].Tag == 2 && !names[0].IsCompound &&
			string(names[0].Bytes) == imagefetch.RegistryHostname
	}
	return false
}

type managedGitBackend struct{}

func (managedGitBackend) Open(
	ctx context.Context, resource remotegitregistry.Resource, grant remotegitregistry.Grant,
	selected remotegitregistry.ByteRange,
) (remotegitregistry.Content, error) {
	var kind registryimages.GitObjectKind
	switch resource.Kind {
	case remotegitregistry.Manifest:
		kind = registryimages.GitManifestObject
	case remotegitregistry.Blob:
		kind = registryimages.GitBlobObject
	}
	if kind == "" || resource.Digest != grant.Digest || selected.Offset < 0 || selected.Length <= 0 ||
		selected.Offset > grant.Size || selected.Length > grant.Size-selected.Offset ||
		(!selected.Partial && (selected.Offset != 0 || selected.Length != grant.Size)) {
		return remotegitregistry.Content{}, errs.New(
			errs.KindInternal,
			"managed Git registry selection is inconsistent",
		)
	}
	repository := gitdelivery.ImageRepository(gitdelivery.Target{ServiceID: resource.ServiceID}, resource.RequestID)
	request := registryimages.GitObjectRequest{
		Repository: repository, Kind: kind, Digest: grant.Digest, Size: grant.Size, Head: selected.Head,
	}
	if selected.Partial {
		request.Range = &registryimages.GitObjectRange{
			Start: selected.Offset,
			End:   selected.Offset + selected.Length - 1,
		}
	}
	object, err := (registryimages.Local{}).OpenManagedGitObject(ctx, request)
	if err != nil {
		return remotegitregistry.Content{}, err
	}
	return remotegitregistry.Content{Body: object.Body, MediaType: object.MediaType, Size: selected.Length}, nil
}
