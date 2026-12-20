package s3compatible

import (
	"context"
	"io"
	"net/http"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ReadExact scopes the explicit credential provider and HTTP transport to a
// single immutable object receive. No client remains available for reuse.
func ReadExact(ctx context.Context, config Config, object backupobject.Object, destination io.Writer) error {
	if err := validateConfig(config); err != nil {
		return err
	}
	settings := newAWSConfig(config)
	transport := settings.HTTPClient.(*http.Client)
	defer transport.CloseIdleConnections()
	client := s3.NewFromConfig(settings, func(options *s3.Options) {
		options.BaseEndpoint = aws.String(config.Endpoint)
		options.UsePathStyle = config.PathStyle
	})
	adapter := &Adapter{config: config, client: client}
	return adapter.GetExact(ctx, object, destination)
}
