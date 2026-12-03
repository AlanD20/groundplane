package operatorchatblueprint

import (
	"github.com/AlanD20/groundplane/internal/controller/blueprint"
	"github.com/AlanD20/groundplane/pkg/api"
)

type changeCounts struct {
	Create int `json:"create"`
	Update int `json:"update"`
	Remove int `json:"remove"`
	Retain int `json:"retain"`
}

type safePreview struct {
	Target              string                  `json:"target"`
	ApprovalInput       applyInput              `json:"approval_input"`
	Total               changeCounts            `json:"total"`
	ByResource          map[string]changeCounts `json:"by_resource"`
	ReleaseStrategies   map[string]int          `json:"service_release_strategies"`
	EmptyProtectedEntry int                     `json:"empty_protected_entries"`
	Note                string                  `json:"note"`
}

func summarize(review blueprint.OperatorBlueprintReview) safePreview {
	preview := safePreview{
		Target: review.Target, ApprovalInput: approvedInput(review),
		ByResource: make(map[string]changeCounts), ReleaseStrategies: make(map[string]int),
		Note: "Validation does not reserve changes or resolve every image and runtime prerequisite.",
	}
	for _, change := range review.Changes {
		counts := preview.ByResource[change.Resource]
		counts.add(change.Action)
		preview.ByResource[change.Resource] = counts
		preview.Total.add(change.Action)
		if change.ReleaseStrategy != "" {
			preview.ReleaseStrategies[change.ReleaseStrategy]++
		}
		if change.EmptySecretValue {
			preview.EmptyProtectedEntry++
		}
	}
	return preview
}

func (counts *changeCounts) add(action api.BlueprintChangeAction) {
	switch action {
	case api.BlueprintChangeCreate:
		counts.Create++
	case api.BlueprintChangeUpdate:
		counts.Update++
	case api.BlueprintChangeRemove:
		counts.Remove++
	case api.BlueprintChangeRetain:
		counts.Retain++
	}
}
