package postgrescandidateaccess

import "slices"

// AuthorizeCredential verifies the current catalog and restricts a password
// installation to one existing, reviewed connection role.
func (plan Plan) AuthorizeCredential(catalog Catalog, role string) error {
	if _, err := plan.classify(catalog, false); err != nil {
		return err
	}
	if !slices.ContainsFunc(
		plan.review.Credentials,
		func(credential Credential) bool { return credential.Role == role },
	) {
		return unreconciledCredential()
	}
	return nil
}

func (plan Plan) VerifyCredentialTransition(before, after Catalog, role string) error {
	if err := plan.AuthorizeCredential(before, role); err != nil {
		return err
	}
	if err := plan.AuthorizeCredential(after, role); err != nil {
		return err
	}
	before.Roles = slices.Clone(before.Roles)
	for index := range before.Roles {
		if before.Roles[index].Name == role {
			before.Roles[index].Login = true
			break
		}
	}
	expected, err := canonicalCatalogDigest(before)
	if err != nil {
		return err
	}
	observed, err := canonicalCatalogDigest(after)
	if err != nil || observed != expected {
		return unreconciledCredential()
	}
	return nil
}
