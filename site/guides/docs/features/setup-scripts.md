# Setup Scripts

Use a Script to prepare files or run a migration once per Release, even when the Service has several replicas.

## Add a deployment hook

1. In the Environment, open **Workloads → Scripts** and choose **Add Script**.
2. Select the Service, enter the Script body and choose **pre-deploy** to run before new containers start.
3. If several hooks run in this phase for the same Service, set **Hook order**. Lower numbers run first. Ties follow slug order.

**Rolling back an image cannot undo Script writes.** [Back up the data](backups.md) before a migration and make sure repeating the Script is safe.

## Choose where it runs

Use **Service configuration** when the Script needs the application’s network. Choose **Separate container** for isolated setup. Select an image by digest, enter numeric user and group IDs and grant only the Volumes and configuration it needs. This container has no network access.

## Run once on demand

Choose **manual** when adding the Script. Select it and choose **Run**. If you wait for another deployment Task, the Script uses the Release serving after that Task succeeds.

Check the [Task](tasks-and-logs.md) for the exit result and cleanup status. Groundplane discards Script output.
