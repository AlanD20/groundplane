# How Groundplane works

The Controller keeps track of what should run. An Agent on each host starts containers and reports what’s actually running. You can start with both on one Linux machine.

## Organize your apps

A **tenant** groups related projects. A **project** holds environments like staging and production. Inside an environment, create one **service** for each workload, such as a website or a worker.

Share a database by adding a backing connection. Each application needs its own access to the data it uses.

## Keep the Console private

Anyone who can reach the operator API can control the host, including opening a root terminal. Keep it on loopback or a trusted private network. Publish your application through a route, and leave the Console and API private.

## Start here

[Install Groundplane](deployment.md), then [deploy a service](features/services-and-releases.md).
