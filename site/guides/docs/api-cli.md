# Use the CLI or API

The CLI and Console share the same Controller. Use a trusted private address or loopback. Anyone who can reach the operator API has full access.

## Connect and find a Service

Run the CLI on the Controller host or [install it on your workstation](deployment.md#install-the-standalone-cli). Check the connection, then list Services with your Tenant, Project and Environment names.

```sh
groundplane host show
groundplane service list --tenant acme --project storefront --env production
```

Use `--host` with your Controller address when connecting from another machine. Use `groundplane service --help` to see the actions in your installed version.

## Follow a Task

When a command returns a Task ID, use it in the next command. Substitute the ID you received.

```sh
groundplane task show TASK_ID --output json
```

Read `task.status` for the outcome. After success, check the application or data that the operation changed. If a request timed out, check whether it created a Task before issuing another change.

## Make an API request

```sh
curl -fsS http://127.0.0.1:8080/api/v1/host
```

Open `/openapi.json` on your Controller to check paths, fields and required headers. For scoped reads, use the stable IDs returned by the API. If a protected request loses its response, reuse the same `Idempotency-Key` and inputs to resolve it. A `202` response gives you a Task ID to follow.
