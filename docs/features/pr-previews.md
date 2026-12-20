# Pull request previews

Pull request previews give changes in a selected GitHub repository a disposable
Environment and a public HTTPS URL. The policy belongs to one Project and applies
to pull requests from that repository targeting the configured base branch.

This flow is in integration for 0.0.2. Live GitHub delivery, public HTTPS,
cleanup and an in-place upgrade from the installed predecessor require
end-to-end qualification. See the [preview qualification cases](../qa-matrix.md#pull-request-previews).

## Before you configure previews

- Use a GitHub App connection owned by the destination Tenant or Project, with
  access to the exact repository. Keep the workflow on a reviewed, protected
  ref and record its commit. Groundplane builds the selected PR head using that
  reviewed workflow. Allow only trusted collaborators to supply PR code and
  Docker build inputs for this path. Fork pull requests have no preview build
  authority. Register and verify a scoped Runner once, then select an eligible
  label and, for a group-scoped selection, the matching GitHub Runner group.
  [Runner setup and access](runners.md#scoped-runner-migration-and-github-deployments)
- Set aside a dedicated IPv4 pool within the installation's Environment network
  range. Each active preview reserves a `/28`. Choose a Project limit from 1 to
  256 that fits those subdivisions. A closing preview holds its allocation
  through cleanup. Groundplane checks conflicting network ownership before
  admission.
- Configure the managed public Host ingress and DNS for the preview hostname
  suffix. For `preview.example.com`, prepare DNS that resolves generated names
  under that suffix to the intended ingress Host and a trusted certificate that
  covers those names. Check reachability from outside the Host. Keep the
  Controller API and Runner registry on their private listeners.
  [Host public ingress](components.md#host-public-ingress)
- Review a stateless HTTP runtime preset with a digest-pinned OCI reference,
  exposed port, loopback readiness path, and CPU and memory limits. The preset
  authorizes desired runtime settings. The PR's verified image is the deploy
  input and must include `curl` for the readiness check. Previews use their own
  Environment and Zone. This preset supplies no production Entries, Secrets,
  Volumes or Backing Services. Changes to the preset produce a new digest.

## Review and apply the Project policy

1. In the Project, open **PR previews** and select **Configure previews** or
   **Edit policy**. Choose the GitHub connection and repository, base branch,
   hostname suffix and preview limit. Enter the reserved IPv4 CIDR in
   **Preview network pool**.
2. Enter the reviewed workflow ID, dispatch ref and exact 40-character commit.
   Select the Dockerfile, build context and scoped Runner. Select a saved
   preset by ID or supply the runtime preset fields. Optionally enter up to
   four names under **Allowed runtime secret names**.
3. Select **Review policy**. Check the resolved installation and repository,
   workflow commit, preset digest, limits and allowed names. Select **Apply reviewed policy**.
   If the policy revision or its reviewed inputs change before Apply, review
   again. Review alone makes no policy change.

GitHub events on the dedicated signed webhook listener can prompt a check sooner.
Bounded outbound polling also checks the repository and recovers missed events.
Groundplane checks the current PR through the selected GitHub App before admitting
work. Once the workflow completes, the Controller verifies the captured PR commit,
scoped job and image digest before handing the image to native Fetch and Deploy.
A later head takes precedence in deployment decisions. Groundplane tracks any
already admitted effects until they settle.

### Assign preview-only runtime secrets

After the preview Environment exists, open **Workloads → Configuration** in that Environment. Create
an encrypted literal Secret for an approved name and grant it only to the
`preview` Service. The next deployment of a verified PR head captures that
Environment's exact saved value. Preview code can read assigned values at
runtime. GitHub, the Runner and the image build receive only the build inputs.

## Inspect a preview and follow cleanup

Use **Inspect a pull request** with its number in **PR previews**. Check the source
and head commit before interpreting the phase, current stage and related Tasks.
Open the returned URL when available. Groundplane displays it after the selected
preview Release is serving and the public hostname is verified. A failed check
or pending stage may leave the URL absent. Use the Task links for deployment,
ingress and cleanup results. [Tasks and logs](tasks-and-logs.md)

Closing or merging the pull request begins retirement. Disabling the policy
stops new preview work and starts retirement of its owned previews. Groundplane
withdraws the hostname, accounts for admitted work, and removes the exact preview
Environment. The allocation returns after settled cleanup. If cleanup needs
attention, inspect the linked native Task and use its recovery action when
available. Preserve pending cleanup and its Task history through a retry.

When inspecting a preview after disabling or replacing its policy, use the
original GitHub connection, installation and repository IDs. The current policy
can refer to a different source even when the PR number matches.

## CLI and API

These CLI commands select a Project slug in the current Tenant. The draft policy
JSON follows the installed Controller's preview review request schema.
Save the complete review output and pass it unchanged to Apply.

```bash
groundplane project preview policy storefront
groundplane project preview review storefront --file policy.json --output json > review.json
groundplane project preview apply storefront --review-file review.json
```

For `groundplane project preview status storefront 42`, also supply
`--connection-scope`, `--connection-id`, `--installation-id` and `--repository-id`.
For `groundplane project preview disable storefront`, supply the exact quoted
policy ETag through `--if-match`. To resolve uncertain Apply or Disable acceptance,
reuse the original `--idempotency-key` and inputs.

The installed Controller's `/openapi.json` defines the equivalent Project preview
policy read, review, apply, disable and status requests. Request scope and the
review revision carry the same meaning across the Console, CLI and API.
[CLI and API usage](../api-cli.md)

## Installed updates

Keep preview policies disabled during an in-place 0.0.2 trial. Prepare matching
Controller, Agent and Console artifacts via **All**, then use the normal update
Task and verify that applications already serving keep their routes, data and
connections across the software handoff. Enable previews as a separate action
once the installed trial and predecessor recovery have passed. A matching
storage schema version of 1 does not prove that an older binary can read every
record written after the feature is enabled. [Update safety](upgrade-safety.md#downgrade-limits)
