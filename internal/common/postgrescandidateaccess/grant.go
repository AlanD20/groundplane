package postgrescandidateaccess

import "slices"

// AuthorizeGrant checks the complete current candidate catalog and the exact
// reviewed owner-to-database edge. False means the exact grant is already
// present. An unsupported or unreviewed relationship never authorizes repair.
func (plan Plan) AuthorizeGrant(catalog Catalog, grant Grant) (bool, error) {
	missing, err := plan.classify(catalog, false)
	if err != nil {
		return false, err
	}
	if !plan.approvedGrant(grant) {
		return false, conflict("PostgreSQL candidate grant is outside the reviewed consumer scope")
	}
	return slices.Contains(missing, grant), nil
}

func (plan Plan) approvedGrant(grant Grant) bool {
	var source, target Credential
	for _, credential := range plan.review.Credentials {
		if credential.Role == grant.Role {
			source = credential
		}
		if credential.Database == grant.Database && credential.Role == grant.DatabaseOwner {
			target = credential
		}
	}
	return source.Role != "" && target.Role != "" && slices.Contains(source.GrantAttachIDs, target.Generation.AttachID)
}

// VerifyGrantTransition checks that the only normalized access change was
// applying the authorized missing grant to the same candidate.
func (plan Plan) VerifyGrantTransition(before, after Catalog, grant Grant) error {
	missing, err := plan.AuthorizeGrant(before, grant)
	if err != nil {
		return err
	}
	if !missing {
		return conflict("PostgreSQL candidate grant transition had no missing approved privilege")
	}
	stillMissing, err := plan.AuthorizeGrant(after, grant)
	if err != nil {
		return err
	}
	if stillMissing {
		return conflict("PostgreSQL candidate did not retain the approved grant")
	}
	before.Access = slices.Clone(before.Access)
	for index := range before.Access {
		row := &before.Access[index]
		if row.Role == grant.Role && row.Database == grant.Database {
			row.Profile = ManagedGrant
			break
		}
	}
	expected, err := canonicalCatalogDigest(before)
	if err != nil {
		return err
	}
	observed, err := canonicalCatalogDigest(after)
	if err != nil {
		return err
	}
	if expected != observed {
		return conflict("PostgreSQL candidate access changed outside the authorized grant")
	}
	return nil
}
