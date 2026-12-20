# AI & agents

Give an assistant the public documentation it needs to understand Groundplane. These files contain product guidance. They don’t grant access to your hosts.

## Find a specific topic

Start with [llms.txt](/llms.txt). It lists the guides by topic so an agent can fetch just the pages relevant to your question.

## Work offline

Download [llms-full.txt](/llms-full.txt) for the complete operator reference, including detailed procedures and limits. It may be too large for a single prompt. Select the relevant sections or index it for search.

## Check API requests

Use the [OpenAPI schema](/openapi.json) for request fields and response types. Compare it with the schema served by your installed Controller before making changes.

Never paste secrets or private configuration into a prompt. To manage permissions for the built-in assistant, see [AI Chat](features/operator-chat.md).
