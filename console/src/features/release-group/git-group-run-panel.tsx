import { useEffect, useId, useRef, useState, type FormEvent } from "react";
import {
  ResourceForm,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useGitDeliveryReplay } from "@/features/git-delivery/replay-runtime";
import type { Environment, ReleaseGroup } from "@/lib/types";
import { GitGroupRunProgress } from "./git-group-run-progress";
import {
  reviewGitGroupRun,
  startGitGroupRun,
  gitGroupIssueText,
  type GitGroupRunReview,
  type GitGroupSourceSelection,
} from "./git-group-run-api";

const fullCommit = /^[a-f0-9]{40}$/;
const runReference = /^op_[0-9A-HJKMNP-TV-Z]{26}$/;

export function GitGroupRunPanel({
  env,
  group,
  open,
  onClose,
  runId,
  onTrack,
}: {
  env: Environment;
  group: ReleaseGroup;
  open: boolean;
  onClose: () => void;
  runId?: string;
  onTrack: (id?: string) => void;
}) {
  const [commits, setCommits] = useState<Record<string, string>>({});
  const [review, setReview] = useState<GitGroupRunReview>();
  const [busy, setBusy] = useState<"review" | "start">();
  const [issue, setIssue] = useState("");
  const [lookup, setLookup] = useState("");
  const live = useRef(false);
  const reviewRequest = useRef<AbortController | undefined>(undefined);
  const lookupId = useId();
  const fieldPrefix = useId();
  const replay = useGitDeliveryReplay();
  const members = group.order.map((name) => ({
    name,
    id: env.services.find((service) => service.name === name)?.id,
  }));
  const scopeKey = JSON.stringify([
    env.id,
    group.id,
    ...members.map(({ id }) => id),
  ]);
  const latestScope = useRef(scopeKey);
  latestScope.current = scopeKey;
  const matchesOrder = (candidate: GitGroupRunReview) =>
    candidate.group_id === group.id &&
    candidate.environment_id === env.id &&
    candidate.sources.length === members.length &&
    candidate.sources.every(
      (source, index) =>
        source.service_id === members[index].id &&
        fullCommit.test(source.commit),
    );
  const pendingStart = replay.pending("start");
  const acceptedReview =
    review && (pendingStart || matchesOrder(review)) ? review : undefined;
  const shownMembers = acceptedReview
    ? acceptedReview.sources.map(({ service_id: id }) => ({
        name: env.services.find((service) => service.id === id)?.name ?? id,
        id,
      }))
    : members;

  useEffect(() => {
    live.current = true;
    return () => {
      live.current = false;
      reviewRequest.current?.abort();
    };
  }, []);
  useEffect(() => {
    if (!open) reviewRequest.current?.abort();
  }, [open]);

  const invalidCommit = members.some(({ id }) => {
    const commit = commits[id ?? ""]?.trim();
    return !!commit && !fullCommit.test(commit);
  });
  const missingMember = members.some(({ id }) => !id);
  const blocked = !!busy || pendingStart;

  async function reviewSources() {
    if (blocked || invalidCommit || missingMember) return;
    const sources: GitGroupSourceSelection[] = members.flatMap(({ id }) => {
      if (!id) return [];
      const commit = commits[id]?.trim();
      return { service_id: id, ...(commit ? { commit } : {}) };
    });
    const request = new AbortController();
    reviewRequest.current?.abort();
    reviewRequest.current = request;
    const requestIsCurrent = () =>
      live.current &&
      !request.signal.aborted &&
      latestScope.current === scopeKey;
    setBusy("review");
    setIssue("");
    setReview(undefined);
    try {
      const result = await reviewGitGroupRun(
        env.id,
        group.id,
        sources,
        request.signal,
      );
      if (!requestIsCurrent()) return;
      if (
        !matchesOrder(result) ||
        !result.review_id ||
        !sources.every(
          (source, index) =>
            !source.commit || result.sources[index].commit === source.commit,
        )
      )
        throw new Error(
          "The reviewed Services changed. Refresh this group and review again.",
        );
      setReview(result);
    } catch (error) {
      if (requestIsCurrent())
        setIssue(gitGroupIssueText(error, "Could not review this Git run."));
    } finally {
      if (live.current && reviewRequest.current === request) {
        reviewRequest.current = undefined;
        setBusy(undefined);
      }
    }
  }

  async function start() {
    if (busy || !acceptedReview) return;
    const body = {
      review_id: acceptedReview.review_id,
      sources: acceptedReview.sources.map(({ service_id, commit }) => ({
        service_id,
        commit,
      })),
    };
    setBusy("start");
    setIssue("");
    try {
      const accepted = await replay.write(
        "start",
        JSON.stringify(body),
        (key) => startGitGroupRun(env.id, group.id, body, key),
      );
      if (!live.current) return;
      if (
        accepted.environment_id !== env.id ||
        accepted.group_id !== group.id ||
        !runReference.test(accepted.id)
      )
        throw new Error(
          "The Controller returned a Git run outside this group.",
        );
      setReview(undefined);
      onTrack(accepted.id);
    } catch (error) {
      if (!live.current) return;
      setIssue(gitGroupIssueText(error, "Could not start this Git run."));
      if (!replay.pending("start")) setReview(undefined);
    } finally {
      if (live.current) setBusy(undefined);
    }
  }

  function showRun(event: FormEvent) {
    event.preventDefault();
    const id = lookup.trim();
    if (blocked || !runReference.test(id)) return;
    setIssue("");
    setReview(undefined);
    onTrack(id);
  }

  return (
    <ResourceForm
      open={open}
      onOpenChange={(next) => {
        if (!next) onClose();
      }}
      editing={!runId}
    >
      <ResourceFormHeader>
        <ResourceFormTitle>
          {runId ? "Git run" : "Deploy from Git"}
        </ResourceFormTitle>
        {!runId && (
          <p className="text-sm text-muted-foreground">
            Review the exact commit for each Service. Groundplane builds and
            fetches every image before the group deploys in the listed order.
          </p>
        )}
      </ResourceFormHeader>
      {runId ? (
        <GitGroupRunProgress
          key={runId}
          env={env}
          groupId={group.id}
          runId={runId}
          onNewRun={() => onTrack()}
          onClose={onClose}
        />
      ) : (
        <>
          <ol className="divide-y divide-border rounded-lg border border-border">
            {shownMembers.map(({ name, id }, index) => {
              const commit = id ? (commits[id] ?? "") : "";
              const field = `${fieldPrefix}-${index}`;
              return (
                <li
                  key={name}
                  className="grid min-w-0 gap-2 p-3 even:bg-muted/25 sm:grid-cols-[minmax(9rem,0.7fr)_minmax(0,1fr)] sm:items-center"
                >
                  <Label
                    htmlFor={id && !acceptedReview ? field : undefined}
                    className="flex min-w-0 items-baseline gap-2"
                  >
                    <span className="tabular-nums text-muted-foreground">
                      {index + 1}.
                    </span>
                    <span className="[overflow-wrap:anywhere]">{name}</span>
                  </Label>
                  {!id ? (
                    <p className="text-sm text-destructive">
                      Service unavailable in this Environment.
                    </p>
                  ) : acceptedReview ? (
                    <code className="break-all text-xs">
                      {acceptedReview.sources[index].commit}
                    </code>
                  ) : (
                    <Input
                      id={field}
                      aria-label={`Commit for ${name}`}
                      aria-invalid={
                        !!commit.trim() && !fullCommit.test(commit.trim())
                      }
                      value={commit}
                      onChange={(event) =>
                        setCommits((previous) => ({
                          ...previous,
                          [id]: event.target.value,
                        }))
                      }
                      placeholder="Bound branch head"
                      spellCheck={false}
                      autoComplete="off"
                      maxLength={40}
                      disabled={blocked}
                      className="font-mono"
                    />
                  )}
                </li>
              );
            })}
          </ol>
          {!acceptedReview && (
            <p className="text-xs text-muted-foreground">
              Leave a commit blank to use the branch head. Enter a full
              40-character SHA to require a specific commit.
            </p>
          )}
          {issue && (
            <p
              role="alert"
              className="whitespace-pre-line break-words text-sm text-destructive"
            >
              {issue}
            </p>
          )}
          <div className="flex flex-wrap justify-end gap-2">
            {acceptedReview && (
              <Button
                type="button"
                variant="outline"
                disabled={blocked}
                onClick={() => setReview(undefined)}
              >
                Edit sources
              </Button>
            )}
            <Button type="button" variant="outline" onClick={onClose}>
              Close
            </Button>
            {acceptedReview ? (
              <Button
                type="button"
                disabled={!!busy}
                onClick={() => void start()}
              >
                {busy === "start"
                  ? "Starting…"
                  : pendingStart
                    ? "Check start request"
                    : "Start Git run"}
              </Button>
            ) : (
              <Button
                type="button"
                disabled={blocked || invalidCommit || missingMember}
                onClick={() => void reviewSources()}
              >
                {busy === "review" ? "Reviewing…" : "Review commits"}
              </Button>
            )}
          </div>
          {!acceptedReview && !pendingStart && (
            <form
              onSubmit={showRun}
              className="flex flex-wrap items-end gap-2 border-t border-border pt-4"
            >
              <div className="min-w-0 flex-1 space-y-2">
                <Label htmlFor={lookupId}>Existing Git run ID</Label>
                <Input
                  id={lookupId}
                  value={lookup}
                  onChange={(event) => setLookup(event.target.value)}
                  placeholder="op_…"
                  spellCheck={false}
                  autoComplete="off"
                  disabled={!!busy}
                />
              </div>
              <Button
                type="submit"
                variant="outline"
                disabled={!!busy || !runReference.test(lookup.trim())}
              >
                Open run
              </Button>
            </form>
          )}
        </>
      )}
    </ResourceForm>
  );
}
