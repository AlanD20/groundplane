package cli

import (
	"fmt"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

type entrySourceOptions struct {
	literal      string
	literalSet   bool
	secretRef    string
	secretRefSet bool
	entryRef     string
	entryRefSet  bool
	factAttach   string
	factGrant    string
	factKey      string
	factSet      bool
}

func buildEntrySource(options entrySourceOptions) (apiTypes.EntrySource, error) {
	set := 0
	if options.literalSet {
		set++
	}
	if options.secretRefSet {
		set++
	}
	if options.factSet {
		set++
	}
	if options.entryRefSet {
		set++
	}
	if set != 1 {
		return apiTypes.EntrySource{}, fmt.Errorf(
			"exactly one of --literal/--value-file, --secret-ref, --fact-attach/--fact-key, or --entry-ref is required",
		)
	}

	switch {
	case options.literalSet:
		return apiTypes.EntrySource{Kind: "literal", Literal: options.literal}, nil
	case options.secretRefSet:
		if options.secretRef == "" {
			return apiTypes.EntrySource{}, fmt.Errorf("--secret-ref must not be empty")
		}
		return apiTypes.EntrySource{Kind: "secret_ref", SecretRef: options.secretRef}, nil
	case options.entryRefSet:
		if options.entryRef == "" {
			return apiTypes.EntrySource{}, fmt.Errorf("--entry-ref must not be empty")
		}
		return apiTypes.EntrySource{Kind: "entry_ref", EntryRef: options.entryRef}, nil
	default:
		if options.factAttach == "" || options.factKey == "" {
			return apiTypes.EntrySource{}, fmt.Errorf("--fact-attach and --fact-key must both be set")
		}
		return apiTypes.EntrySource{
			Kind: "fact", AttachID: options.factAttach, GrantAttachID: options.factGrant, Fact: options.factKey,
		}, nil
	}
}
