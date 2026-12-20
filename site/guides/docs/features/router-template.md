# Customize Caddy routing

Use a custom Caddyfile when you need control over how Caddy handles requests. Start with [Routes and public access](components.md) to choose which Services are reachable.

## Edit the Caddyfile

1. In the Environment, open **Networking → Proxy & tunnel** and configure Caddy.
2. Select **Use a custom Caddyfile**. Expand **View saved router configuration** to compare your changes with the saved file.
3. Enter the complete Caddyfile. Include `{gp.routes}` once to let Groundplane generate the routing rules.

If you write individual rules instead, include every Route’s upstream. For example, `{gp.route:api.example.com:/app/*:upstream}` points to the Service and port for that exact Route. Adding a Route later may require a template change.

## Apply and verify

Save the configuration and follow the Task. Groundplane validates the file before replacing the serving configuration. If validation fails, check the Task for errors and correct the template.

Test each hostname and path after the Task succeeds. A valid Caddyfile can still deny requests you intended to allow. To return to generated routing, clear the custom template and save again.
