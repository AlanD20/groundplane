package workexecution

import "github.com/AlanD20/groundplane/internal/common/ids"

func MoveDestinationDiscardWorkID(task Task) string {
	return ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "move-destination-discard")
}

// IsMoveDiscard identifies the dormant, destination-local compensation Work.
func IsMoveDiscard(task Task, item Item) bool {
	return task.Action == ActionMove && item.ID == MoveDestinationDiscardWorkID(task) &&
		item.TaskID == task.ID && item.Operation == ServiceLifecycle && item.TargetID == task.TargetID &&
		item.TargetName == task.TargetName && item.CreatedAt.Equal(task.CreatedAt) &&
		item.Placement.Executor == Agent && ids.Validate(ids.KindHost, item.Placement.HostID) == nil &&
		len(
			item.Claims,
		) == 1 && item.Claims[0] == (Claim{HostID: item.Placement.HostID, ScopeID: item.TargetID}) &&
		len(item.Dependencies) == 0
}

// MoveDiscardGranted admits the distinct compensation workflow before edge Start.
// Each operation owner must separately prove the immutable destination authority.
func MoveDiscardGranted(task Task, item Item) bool {
	return IsMoveDiscard(task, item) && task.Stop != nil && task.MoveCutover == nil
}
