# Secrets and backup destinations

## Store or update reusable configuration

Open **Configuration → Add configuration** in your Project or on the Platform. Choose **Variable**, **Secret** or **File**. A Project value with the same key takes precedence over a Platform value. Choose encryption separately from whether the value is hidden on screen.

Use **Edit** on the owning page to replace a value. To paste several values or import a local dotenv file, use **Bulk edit → Variables** or **Bulk edit → Secrets**. Only submitted keys are written. If a batch fails partway through, check which keys already saved before retrying.

Reference the saved value from an [Environment Entry](storage-and-entries.md) and Deploy the Service when it needs the new value.

## Add a backup destination

1. In your Environment, open **Delivery & recovery → Backup destinations → Add destination**. Enter the S3-compatible endpoint, bucket, region, addressing and credentials.
2. To use credentials from the Environment, first create a protected configuration value for each credential and set **Available to → Backup Connectors only**. In the destination form, select **Environment Configuration** and pick the right Entry for each field.
3. Choose **Test connection** and follow the Task to check storage permissions. Save the destination separately, then select it in your [backup policy](backups.md).

Use a new destination when moving to another bucket. Keep the existing destination and its access while you still need the old recovery points.
