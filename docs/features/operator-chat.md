# AI Operator Chat

AI Chat is an opt-in tool beside **Terminal** in the Console. It uses the
Controller's installed API and product reference, recent observations, and
explicitly authorized tools. Groundplane retains tool authority and never
gives a model a Controller, Runner, or Host credential.

## Enable private access

Configure the private HTTPS Console origin in the Controller's local
configuration. Use the same HTTPS hostname that the operator opens in the
browser. Keep the existing Console listener on a private interface and
terminate TLS through the installed private access path. A reverse proxy must
connect to the Controller over loopback, preserve the public-facing Host
header, and replace `X-Forwarded-Proto` with `https` for TLS requests.

```yaml
operator_chat:
  origin: "https://gp.example.internal"
```

After the Controller loads the configuration, issue an invitation locally.
Grant the exact host permissions the operator needs.

```sh
sudo groundplane operator-chat invite operator --allow-resources --controller
```

Without `--tenant`, `--allow-resources` grants access to resources across
Groundplane. To limit an operator to named Tenants, repeat `--tenant` with
each Tenant slug. The Controller records their stable IDs, so renaming a Tenant
preserves its grant and reusing a slug does not transfer it to another Tenant.

```sh
sudo groundplane operator-chat invite operator --allow-resources --tenant acme --tenant demo --controller
```

Tenant grants are set at invitation and apply to every chat for that operator.
Platform-wide actions require global resource access. Host permissions are
separate.

Add `--agent-host HOST_ID` for one or more enrolled Agent hosts or
`--all-hosts` for the Controller and currently enrolled Agent hosts.
Use `--agent-host controller` for the local Agent on the Controller host
after it enrolls.
Add `--allow-write` if that operator may approve changes. Revoke a
credential and any active access with
`sudo groundplane operator-chat revoke-operator OPERATOR_ID`.

Open the one-time setup link to go straight to PIN enrollment. You can also
open **AI Chat** and choose **Use an invitation** to enter a code. Set an
8–12 digit PIN for this browser, or enroll a passkey. On later visits, enter the PIN to unlock
the enrolled browser. Its enrollment lasts up to 90 days. If you clear site
data, forget your PIN, or switch browsers, ask an administrator for a new
invitation. An administrator can revoke the old operator access.

## Connect a model

In **Model connections**, choose an OpenAI or Anthropic API key, or
**Continue with ChatGPT** for eligible plan usage. Set up the Groundplane
Desktop Helper once on the computer running your browser. Use the same
private HTTPS Console address you open in that browser.

```sh
groundplane --host https://gp.example.internal operator-chat desktop
```

With the helper running, choose **Continue with ChatGPT** and authorize
access in the OpenAI tab. Return to the Console and select the connected
account. The helper accepts requests on `127.0.0.1:14557` and checks each
handoff against the configured Controller. The Controller stores the model
connection encrypted. Usage depends on account eligibility and limits.

If the helper is unavailable, choose **Use CLI instead** to complete the
same sign-in with a one-time handoff code.

## Work in a chat

- **Read only** allows reference lookup and authorized diagnostics.
- **Read + write** lets the chat propose a change for operator approval.
  Review the action, target, and exact inputs before approving.
- **All**, **Controller**, and **Agents** control Linux host access.
  **Agents** lets you select individual enrolled hosts or all eligible
  Agents. Groundplane checks the selected identities on tool calls.
- When access changes, Groundplane builds a fresh model context.
  An earlier transcript remains visible to the operator until the chat
  expires. It does not get replayed into the narrowed model context.
- Accepted Groundplane work appears as a normal Task. **Stop** cancels
  model work and invalidates pending proposals. Running native Tasks keep
  their own lifecycle.
- Use **Delete conversation** to remove the transcript and revoke pending
  proposals. Groundplane retains action audit records and accepted Tasks.

The CLI can use a short-lived credential from **Model connections →
CLI access**. Store it in an owner-only file and pass `--session-file`
to the operator-chat command. Use `groundplane operator-chat --help` for
the installed command inventory.

See [Product scope](../mvp.md#supported-deployment-and-trust-boundary) for
the trust boundary and [QA matrix](../qa-matrix.md#ai-operator-chat) for
qualification cases.
