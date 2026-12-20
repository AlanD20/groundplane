# AI Operator Chat

AI Chat is an opt-in tool beside **Terminal** in the Console. It uses the
Controller's installed API and product reference, recent observations, and
explicitly authorized tools. Groundplane retains tool authority and never
gives a model a Controller, Runner, or Host credential.

## Enable private access

1. Open **AI Chat** beside **Terminal**. If chat is disabled, the panel opens
   **Set up AI Chat** and fills **Console address** with your current address.
2. Use the exact private HTTPS address you open in your browser, including the
   port if needed. If you enter a different address, choose **Open HTTPS
   Console** to continue setup there.
3. Choose **Enable AI Chat** from that address. The Controller checks that the
   request reached the Console over HTTPS at the supplied address before
   enabling chat. It saves the address across restarts. Repeating setup at
   the saved address is safe.

Use an existing private HTTPS listener. For a hostname, the Controller must
resolve it only to private LAN IPv4, Tailscale IPv4 or loopback addresses. For an
IP address, use a certificate trusted by the browser with that address in its
IP subject alternative names. Terminate TLS on the private access path. A
reverse proxy must connect to the Controller over loopback, preserve the
browser's Host header, and set `X-Forwarded-Proto` to `https` for TLS requests.

The CLI can enable chat through the same private HTTPS listener. The optional
`--origin` must match the HTTPS address in `--host`.

```sh
groundplane --host https://192.168.1.20:8443 operator-chat setup
```

For installations that manage the address in the Controller's local
configuration, `operator_chat.origin` takes precedence over the saved address.

```yaml
operator_chat:
  origin: "https://192.168.1.20:8443"
```

Once chat is enabled, the browser opens its AI Chat session automatically.
Access is based on the same trusted private network as the Console and Host
terminal. Use the same browser profile to reopen your model connections and
saved chats. Browser cookies distinguish chat activity and ownership within
this private boundary. The cookie expires after 90 days. If you clear it,
switch profiles, or let it expire, reconnect your model in the new browser
session.

## Connect a model

Choose **Connect model** or **Connections** in the AI Chat header to open
**Model connections**. Choose an OpenAI or Anthropic API key, or
**Continue with ChatGPT** for eligible plan usage. On the computer with your
browser, run the [standalone CLI install command](../deployment.md#install-the-standalone-cli)
or copy the same command from **Set up the Desktop Helper** in Model connections.
From the folder containing the extracted CLI, start the helper with the exact
private HTTPS Console address you use in the browser.

```sh
./groundplane --host https://192.168.1.20:8443 operator-chat desktop
```

If the CLI is already on your PATH, use `groundplane` as the command. Wait for
the helper to report that it is ready, keep the terminal open, then choose
**Continue with ChatGPT** and authorize access in the OpenAI tab. Return to the
Console. If you have more than one connection, choose an **Account** above the
message box, then choose a **Model**. The ChatGPT picker uses that account’s
catalog. Choosing a different model starts a new conversation.
Use **Add connection** to connect another account. The helper accepts requests
on `127.0.0.1:14557` and checks each handoff against the configured Controller.
The Controller encrypts connection credentials. Usage depends on account
eligibility and limits. API-key connections use the model entered when you add
the connection.

If the helper is unavailable, choose **Use CLI instead** to complete the
same sign-in with a one-time handoff code.

## Work in a chat

Press Enter to send a message or Shift+Enter to insert a line break. On a wide
screen, drag the panel’s left edge to resize it, or focus **Resize AI Chat panel**
and use Left or Right. The browser remembers the width. Use **Expand chat to
full tab** to show the conversation and saved chats side by side, and
**Restore chat side panel** to return to the workspace.

- **Read only** allows reference lookup and authorized diagnostics.
- Console navigation guidance requires verified matching source for the
  Controller and the active Console bundle. The Controller API, CLI and
  Blueprint reference remains available during independent Console updates.
- A new chat for a platform operator can use the current route and any selected
  Service or Task as a starting hint. Groundplane verifies access when a tool
  looks up the resource.
- In Task details, choose **Discuss in AI Chat** to attach the Task to the next
  message. You can remove the attachment before sending. Groundplane checks the
  Task against the current chat grant before sharing its ID with the model.
  The attachment applies to one message and keeps the current conversation.

  ```sh
  groundplane operator-chat send CHAT_ID "Explain this Task's result" --task-id task_01J00000000000000000000000
  ```
- For a Service incident, give the Service name and its known Project and
  Environment. The chat can resolve the workload and check configured intent,
  observed replicas, and the linked deployment or lifecycle Task. Open
  **Tool activity** to inspect what Groundplane checked.
- **Read + write** lets the chat propose a change for operator approval.
  Review the action, target, and exact inputs before approving.
- **All**, **Controller**, and **Agents** control Linux host access.
  **Agents** lets you select individual enrolled hosts or all eligible
  Agents. Groundplane checks the selected identities on tool calls.
- In **Read + write**, select **Ask every time**, **Auto-approve exact rules**,
  or **No approval** for restricted host commands. Each auto-approval rule
  matches one selected host and the exact executable with literal arguments
  or the exact script. Other commands in that mode still prompt for review.
  The policy applies only to restricted commands. Groundplane mutations and
  privileged diagnostics follow their own approvals.
- Checking a saved Secret always requires a separate, one-use approval.
  The Controller can check JSON, PEM, hex, or Base64 locally. You can also
  ask for a provider check and explicitly approve sharing the named Secret
  with the model connection shown on the approval card. The chat records
  only the format result. A change to the Secret or approved destination
  requires fresh approval.
- Restricted commands run as a dedicated unprivileged user in a temporary
  workspace on the selected host. The workspace exposes no host mounts,
  credentials, Docker socket, or network peers. The command result includes
  the exit status and bounded output. The host needs the pinned shell image
  preloaded and a current Agent for remote execution.
- When access changes, Groundplane builds a fresh model context.
  The earlier transcript stays visible. The narrowed model context starts fresh.
- Accepted Groundplane work appears as a normal Task. **Stop** cancels
  model work and invalidates pending proposals. Running native Tasks keep
  their own lifecycle.

Preload the restricted shell image on each host where you want to run commands.

```sh
sudo docker pull docker.io/library/busybox@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec
```

## Find a saved chat

Open **Chat history** from the AI Chat header. In the expanded view, this
button hides or shows the saved chats sidebar. Chats are sorted by most
recent activity. Select a chat to read its transcript. If its live session has
expired or the Controller has restarted, it opens read-only with no hosts
selected and a fresh model context. You can continue on the original model
when its connection is still available.

An open AI Chat can resume its live stream after a connection loss. The Console
keeps your unsent message and Task attachment with their conversation while you
switch between saved chats in the same tab. When the Controller reopens a saved
chat after disconnection, the Console restores its transcript and keeps the
draft. An uncertain submission needs an explicit retry. Review new proposals
under the reopened chat's current access.

The Controller saves prompts and completed replies locally. History shows
the latest 512 saved messages per chat. Links to recent accepted Tasks
reappear after a restart once the Controller verifies the native Task still
exists. An interrupted approval never resubmits the Task. Live tool output
and pending approval controls expire with the live session. Use **Delete**
in history to remove a saved chat and revoke pending proposals. Accepted Tasks
and action audit records retain their own lifecycle.

The CLI can use a short-lived browser credential from **Model connections →
CLI access**. Store it in an owner-only file and pass `--session-file`
to the operator-chat command. Use `groundplane operator-chat --help` for
the installed command inventory.

Use `groundplane operator-chat models <connection-id>` to list model slugs.
Choose a slug with `groundplane operator-chat start <connection-id> --model <slug>`.
Use `groundplane operator-chat history` to list saved chats and
`groundplane operator-chat open <chat-id>` to reopen one.
Use `groundplane operator-chat events <chat-id>` to follow a chat from the start
of its current stream. To resume from an event, pass `--after <sequence>` and the
`--stream-id <stream-id>` reported by `start` or `open` for that stream. These
map to the API's `after` and `stream_id` query parameters. If a stream is replaced,
reopen the saved chat and follow from the start of its new stream.
Use `groundplane operator-chat access <chat-id> --mode read_write --hosts controller`
with `--host-command-policy-file` to supply a restricted-command review
policy. The default is to ask every time. The file uses the same
`host_command_policy` fields documented by the installed API.

See [Product scope](../mvp.md#supported-deployment-and-trust-boundary) for
the trust boundary and [QA matrix](../qa-matrix.md#ai-operator-chat) for
qualification cases.
