# Write a Blueprint

## Start with the Environment you want to change

Open the Environment's **Workloads → Blueprint** and export the **Saved Blueprint** as YAML. Use its `kind`, `schema` and `metadata` for that Environment. If you are starting from scratch, create the Tenant, Project and Environment first and choose an available network pool.

## Describe your Service

Under `services`, give each Service a name and select its container image. For example, an API might use `registry.example/my-api:1.0` and `expose: ["8080"]`. Fetch the image on the Host and attach the Service to a declared network. A port listed under `expose` is available on the container network. To give it an HTTP address, configure a Route and enable a router.

Keep actual secret values in [Configuration](features/secrets-and-connectors.md). In YAML, reference the saved Secret or declare a protected Entry with an empty value and fill it in from the Console.

## Check the changes before applying

[Open your file as a draft](features/blueprints.md) and review the proposed resources. Keep existing declarations you want to preserve. Full Apply can remove omitted resources, and persistent Volumes require a separate removal action. Check the target and deployment strategy, then follow the Apply Task to see what ran.
