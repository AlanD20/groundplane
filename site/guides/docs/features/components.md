# Routing and public access

## Route traffic to a Service

1. Open **Networking → Routes** in the Environment. Choose the Service, target port and path. For a public Route, enter a lowercase hostname.
2. Open **Proxy & tunnel**. Choose Caddy for HTTP or Envoy if you also need TCP or UDP. Select a Zone shared with the Service and enable the router.
3. Check that the Route is served. For custom HTTP rules, see [Caddyfile templates](router-template.md).

**Changing proxy engines can interrupt traffic.** Existing Service proxies need the Recreate strategy to switch engines.

## Publish a hostname

**This can expose your application to the internet.** On a Host configured for public ingress, open **Host → Overview → Public ingress**.

1. Select **Set up ingress** or **Configure ingress**. Enable direct public HTTPS, choose approved addresses and select every Route for the hostname.
2. Select **Review changes**. Check DNS and firewall settings, then select **Apply ingress changes**.
3. Wait for the Task to succeed. Test HTTPS from outside the Host.

## Take a site offline

Remove its Routes from the Host selection, review and apply. To stop the listener, first apply an empty Route selection and wait for success. Then clear **Enable direct public HTTPS** and apply again. Check Cloudflare separately if a Tunnel also serves the site.
