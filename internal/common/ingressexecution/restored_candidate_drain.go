package ingressexecution

// RestoredCandidateDrain identifies the exact live incumbent and the candidate
// whose previously admitted requests may still be running.
type RestoredCandidateDrain struct {
	Source             Receipt                `json:"source"`
	Candidate          Receipt                `json:"candidate"`
	SourceReleaseID    string                 `json:"source_release_id"`
	CandidateReleaseID string                 `json:"candidate_release_id"`
	RouteKey           string                 `json:"route_key"`
	Host               string                 `json:"host"`
	Path               string                 `json:"path"`
	Process            [16]byte               `json:"process"`
	Manifest           PrivateEdgeObservation `json:"manifest"`
}
