import type { GitRunnerSelector } from "./types";

type RunnerSelectorCounts = Pick<
  GitRunnerSelector,
  "matching" | "online" | "available"
>;

export function runnerSelectorReadiness(
  selector: RunnerSelectorCounts,
): Pick<GitRunnerSelector, "status" | "detail"> {
  if (selector.available > 0) {
    return {
      status: "ready",
      detail: `${selector.available} ready of ${selector.matching} matching`,
    };
  }
  if (selector.online > 0) {
    return {
      status: "busy",
      detail: `${selector.online} online and busy of ${selector.matching} matching · builds queue`,
    };
  }
  if (selector.matching > 0) {
    return {
      status: "offline",
      detail: `All ${selector.matching} matching Runners are offline. Bring one online before deploying.`,
    };
  }
  return {
    status: "ineligible",
    detail: "No registered Runner is eligible for this label and group.",
  };
}

export function runnerPoolCanQueue(status: GitRunnerSelector["status"]) {
  return status === "ready" || status === "busy";
}
