# Backing Services

## Connect an application

1. In the application's Environment, open **Networking → Backing connections → Connect backing service**.
2. Pick the application Service and the shared instance. For PostgreSQL or MySQL, choose a new database and role or reuse an existing connection's credentials.
3. Choose **Connect service** and wait for provisioning. Open **Connection values** to inspect what was issued. Add the values your app needs as [Configuration Entries](storage-and-entries.md) and Deploy the application.

## Change PostgreSQL settings

In the Backing Service, open **Runtime & image → Edit**. For a patch update, fetch the new PostgreSQL 16 Alpine image in **Host → Images** first. Choose **Save settings**, then **Redeploy** to compare the replacement and see which applications are affected. Direct requires a maintenance window. Managed keeps the endpoint, and clients may need to reconnect.

## Roll back a replacement

Open the completed runtime-change or restore Task and choose its rollback review when available. It brings the retained primary, data and settings back into service. If the replacement accepted or may have accepted writes, you must approve losing those writes. Follow the rollback Task and check that clients reconnect.

## Remove an instance

Disconnect every consumer first. For a Custom instance with a before-stop hook, complete **Remove containers**. Then choose **Runtime & image → Delete Backing Service** and confirm the slug. This permanently deletes the instance's persistent data. For recovery options, see [Backups & restore](backups.md).
