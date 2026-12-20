# Before you go live

Start with a staging environment that resembles production. Check the behavior you depend on with your own host, network and storage.

## Check the platform

Use the [installation guide](deployment.md) to check the operating system and CPU architecture. A published binary alone doesn’t tell you which upgrade and recovery paths have been tested.

## Rehearse recovery

Make a backup and restore a disposable copy before trusting a schedule with production data. Check that the application can reconnect and that its data matches the recovery point.

The recovery options depend on the database engine. Whole-instance restore is available for PostgreSQL 16. MySQL 8.4 supports individual database restore. Don’t rely on a database backup to protect files in a separate volume.

## Check an update

Keep a request running against your application while you update Groundplane in staging. Check the [update guide](features/upgrade-safety.md) for what should stay available.
