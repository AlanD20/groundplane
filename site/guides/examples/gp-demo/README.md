# Try the demo app

The demo pairs a static website with a small API. Use it to see whether requests reach the right service.

## What you need

Use a test environment, the Groundplane CLI and Docker. Build the two images on the Agent host. To publish the demo you also need a dedicated Cloudflare Tunnel and a hostname.

## Verify the result

Follow the build and deploy commands in the full walkthrough. Open the website, send a message and check the API response. The request counter is held in memory and resets when the API restarts.
