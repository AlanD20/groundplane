import assert from "node:assert/strict";
import test from "node:test";
import {
  canConnectGitHubInstallation,
  githubInstallationURL,
  githubRegistrationConsoleOrigin,
  githubRegistrationContinuation,
  githubRegistrationLaunchURL,
  githubRegistrationOriginRecovery,
} from "../features/git-delivery/github-app-registration-gateway.ts";

const scope = { kind: "project", id: "project-1" };
const id = "ghr_01M8NX4QWR6HN8A45Y0RK8JKGV";
const origin = "https://100.70.0.1:7443";
const token = "A".repeat(43);

test("the address field accepts private origins and rejects unsafe URL forms", () => {
  for (const [entered, expected] of [
    [" https://localhost:7443/ ", "https://localhost:7443"],
    ["http://127.0.0.1:80", "http://127.0.0.1"],
    ["http://172.30.246.4:8080", "http://172.30.246.4:8080"],
    [origin, origin],
  ]) {
    assert.equal(githubRegistrationConsoleOrigin(entered), expected);
  }
  for (const entered of [
    "https://localhost:7443/workspace",
    "https://localhost:7443/?view=integrations",
    "https://localhost:7443/#callback",
    "https://user:password@localhost",
    "https://example.com",
    "https://100.128.0.1",
    "https://172.32.0.1",
    "http://127.1",
    "http://127.000.0.1",
    "http://127.0.0.256",
    "http://localhost:65536",
    "http://localhost:0",
    "javascript:alert(1)",
  ]) {
    assert.equal(githubRegistrationConsoleOrigin(entered), undefined);
  }
});

test("only a Controller-approved alternate keeps the workspace and drops callback state", () => {
  const current = new URL(
    "http://172.30.246.4:8080/t/demo/site/staging?view=integrations&githubRegistration=temporary&code=temporary&state=temporary#unused",
  );
  const primary = "https://localhost:7443";
  const recover = (requested, approved = `${primary}, ${origin}`) =>
    githubRegistrationOriginRecovery(requested, current, approved);
  const requested = recover(origin);
  assert.equal(requested.approved, true);
  assert.equal(
    requested.destination?.href,
    origin + "/t/demo/site/staging?view=integrations",
  );
  const rejected = recover("https://127.0.0.1:65535");
  assert.equal(rejected.approved, false);
  assert.equal(
    rejected.destination?.href,
    primary + "/t/demo/site/staging?view=integrations",
  );
  assert.deepEqual(recover(current.origin, current.origin), { approved: true });
  assert.deepEqual(recover(origin, ""), { approved: false });
  assert.deepEqual(
    recover(origin, "https://example.com, https://user@localhost"),
    { approved: false },
  );
});

test("launch navigation preserves the fragment and exact same-origin registration", () => {
  const path = `/github/app-registration/launch?id=${id}&scope_kind=project&scope_id=project-1`;
  const offered = `${origin}${path}#${token}`;
  assert.equal(
    githubRegistrationLaunchURL(offered, origin, scope, id)?.href,
    offered,
  );
  assert.equal(
    githubRegistrationLaunchURL(`${path}#${token}`, origin, scope, id)?.href,
    offered,
  );
  for (const offeredURL of [
    `https://outside.example${path}#${token}`,
    `https://untrusted.example@100.70.0.1:7443${path}#${token}`,
    `${origin}${path.replace("launch", "return")}#${token}`,
    `${origin}${path}&token=${token}`,
    `${origin}${path}&token=${token}#${token}`,
    `${origin}${path}#short`,
    `${origin}${path.replace("project-1", "project-2")}#${token}`,
    `${origin}${path.replace("scope_kind=project", "scope_kind=tenant")}#${token}`,
    `${origin}${path.replace(id, "different-id")}#${token}`,
  ]) {
    assert.equal(
      githubRegistrationLaunchURL(offeredURL, origin, scope, id),
      undefined,
    );
  }
});

test("return reads one canonical registration ID without using callback credentials", () => {
  const query = (input) =>
    githubRegistrationContinuation(new URLSearchParams(input));
  assert.equal(query(`view=integrations&githubRegistration=${id}`), id);
  assert.equal(query("code=secret&state=untrusted"), undefined);
  assert.equal(
    query(`githubRegistration=${id}&githubRegistration=${id}`),
    undefined,
  );
  assert.equal(query(`githubRegistration=${id.toLowerCase()}`), undefined);
});

test("installation link matches the reviewed App at the fixed GitHub origin", () => {
  const installURL = "https://github.com/apps/example-app/installations/new";
  assert.equal(githubInstallationURL(installURL, "example-app"), installURL);
  assert.equal(githubInstallationURL(installURL, "other-app"), undefined);
  assert.equal(
    githubInstallationURL(
      installURL.replace("github.com", "untrusted.example"),
      "example-app",
    ),
    undefined,
  );
  assert.equal(
    githubInstallationURL(
      `${installURL}?next=https://untrusted.example`,
      "example-app",
    ),
    undefined,
  );
  assert.equal(githubInstallationURL(installURL, "../example-app"), undefined);
});

test("only a verified installation scoped to selected repositories can be chosen", () => {
  const eligible = { eligibility: "eligible", repositorySelection: "selected" };
  assert.equal(canConnectGitHubInstallation(eligible), true);
  assert.equal(
    canConnectGitHubInstallation({ ...eligible, repositorySelection: "all" }),
    false,
  );
  for (const eligibility of [
    "suspended",
    "wrong_account",
    "all_repositories",
    "permissions_changed",
    "no_repositories",
  ]) {
    assert.equal(
      canConnectGitHubInstallation({ ...eligible, eligibility }),
      false,
    );
  }
});
