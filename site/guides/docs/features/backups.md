# Backups & restore

## Back up an Environment

1. In **Delivery & recovery → Backup destinations**, add and test your [storage destination](secrets-and-connectors.md).
2. In **Backups & restore → Edit policy**, choose the destination, sources, schedule and how many points to keep. Enable the policy and save.
3. Choose **Backup now**. Follow the Task and check for a verified recovery point for each source you selected.

## Restore one source

Select a verified recovery point. Check its target and capture time, then open its restore review. **Overwrite and restore** discards changes made after capture.

- A database restore replaces the selected database and briefly pauses its consumers. Other databases stay current.
- A Volume restore replaces the files and briefly stops workloads using the Volume.
- A configuration restore replaces the Environment's Entries and values. Running processes load the restored environment on their next Deploy.

Follow the Task and check the restored data.

## Restore a PostgreSQL instance

In the **Backing Service**, open **Backups & restore** and select a whole-instance recovery point. Choose **Review restore** and check the cutoff, affected applications and runtime settings. Applying restores every database, role and grant to the selected point.

**Replace instance with this database** uses a single database point. The replacement excludes the other databases and their access.

## Manage old points and keys

Deleting a recovery point permanently removes its archive. To retain access to older points, export and securely store the identity before rotating it in **Environment → Settings → Encryption key**.
