# Volumes and Entries

## Add persistent storage to a Service

1. In the Environment, open **Workloads → Volumes → Add Volume**.
2. In the Service, open **Storage → Add mount**. Select the Volume, enter an absolute container path such as `/app/data` and choose read-only access if the Service only reads the files.
3. Save and Deploy the Service. Removing the mount later leaves the Volume and its files available.

## Save configuration for an application

Open **Workloads → Configuration → Add configuration** in the Environment. Choose a variable, secret or file, then choose which Services can use it under **Available to**. Use **Connection value** to select a credential from a [Backing Service connection](backing-services.md). Choose **Backup Connectors only** for a protected literal that should only supply backup credentials.

Changes are saved immediately in the Console. Deploy the affected Service or [Apply its Blueprint](blueprints.md) to activate them. A stopped Service stays stopped unless you choose an action that starts it.

## Give an application a different variable name

Save a secret such as `APP_R2_SECRET_ACCESS_KEY` in the Environment and choose **References only**. Add an alias named `R2_SECRET_ACCESS_KEY`, select that secret and choose the Services that need it. Those Services get only the application key. Rotate the secret in one place and redeploy the Services to pick up the change. Keep backup credentials separate under **Backup Connectors only**.

## Remove a Volume

In **Volumes**, choose **Remove volume** and check its mounts, backup references and the exact Volume key in the review. Removing a Volume permanently deletes its data. Check that you have a [recovery point](backups.md) if you need to keep a copy, and follow the removal Task.
