# AI Operator Chat

AI Chat is an opt-in tool beside **Terminal** in the Console. It uses the
Controller's installed API and product reference, recent observations, and
explicitly authorized tools. Groundplane retains tool authority and never
gives a model a Controller, Runner, or Host credential.

## Enable private access

Configure the private HTTPS Console origin in the Controller's local
configuration. Use the exact HTTPS address the operator opens in the browser.
You can use a private hostname, a private LAN or Tailscale IPv4 address, or
loopback. For an IP address, use a certificate trusted by the browser with that
address in its IP subject alternative names. Terminate TLS on the private
access path. A reverse proxy must connect to the Controller over loopback,
preserve the browser's Host header, and set `X-Forwarded-Proto` to `https`
for TLS requests.

```yaml
operator_chat:
  origin: "https://192.168.1.20:8443"
```

After the Controller loads the configuration, open **AI Chat**. Access is
based on the same trusted private network as the Console and Host terminal.
The browser opens its AI Chat session automatically. Use the same browser
profile to reopen your model connections. Browser cookies distinguish chat
activity and ownership within this private boundary. The cookie expires after
90 days. If you clear it, switch profiles, or let it expire, reconnect your
model in the new browser session.

## Connect a model

In **Model connections**, choose an OpenAI or Anthropic API key, or
**Continue with ChatGPT** for eligible plan usage. Set up the Groundplane
Desktop Helper once on the computer running your browser. Use the same
private HTTPS Console address you open in that browser.

```sh
groundplane --host https://192.168.1.20:8443 operator-chat desktop
```

With the helper running, choose **Continue with ChatGPT** and authorize
access in the OpenAI tab. Return to the Console, choose a **Model** from the
connected account's catalog, and start a chat. Your selection applies to that
chat. To use a different model, start another chat with the same connection.
Use **Add connection** to connect another account. The helper accepts requests
on `127.0.0.1:14557` and checks each handoff against the configured Controller.
The Controller encrypts connection credentials. Usage depends on account
eligibility and limits. API-key connections use the model entered when you add
the connection.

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

The CLI can use a short-lived browser credential from **Model connections →
CLI access**. Store it in an owner-only file and pass `--session-file`
to the operator-chat command. Use `groundplane operator-chat --help` for
the installed command inventory.

Use `groundplane operator-chat models <connection-id>` to list model slugs.
Choose a slug with `groundplane operator-chat start <connection-id> --model <slug>`.

See [Product scope](../mvp.md#supported-deployment-and-trust-boundary) for
the trust boundary and [QA matrix](../qa-matrix.md#ai-operator-chat) for
qualification cases.
