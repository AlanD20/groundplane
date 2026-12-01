import { useState, type ComponentProps } from "react";
import { useSearchParams } from "react-router-dom";
import { createGitHubAppRegistrationGateway } from "./github-app-registration-api";
import {
  githubRegistrationContinuation,
  registrationContinuationKey,
} from "./github-app-registration-gateway";
import { GitHubConnectionsRuntime } from "./github-connections-runtime";
import { useGitDeliveryReplay } from "./replay-runtime";

type Props = Omit<
  ComponentProps<typeof GitHubConnectionsRuntime>,
  "registration"
>;

export function GitHubConnectionSettings(props: Props) {
  return (
    <ScopedSettings key={`${props.scope.kind}/${props.scope.id}`} {...props} />
  );
}

function ScopedSettings(props: Props) {
  const replay = useGitDeliveryReplay();
  const [gateway] = useState(() =>
    createGitHubAppRegistrationGateway(replay.write),
  );
  const [search, setSearch] = useSearchParams();
  const continuationId = githubRegistrationContinuation(search);

  function consumeContinuation() {
    if (!continuationId) return;
    const next = new URLSearchParams(search);
    next.delete(registrationContinuationKey);
    setSearch(next, { replace: true, preventScrollReset: true });
  }

  return (
    <GitHubConnectionsRuntime
      {...props}
      registration={{
        gateway,
        continuationId,
        onContinuationConsumed: consumeContinuation,
      }}
    />
  );
}
