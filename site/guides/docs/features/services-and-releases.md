# Services and Releases

## Deploy an image

1. Open the Project or Environment and choose **Deploy an image**. Select the target and an image available on the host.
2. For a new Service, choose a private Zone, container port and readiness path. The generated health check needs `curl` in the image.
3. Review the Blueprint, including changes to shared resources, before applying. Follow the [Task](tasks-and-logs.md), then check [Monitoring](monitoring.md) for ready replicas.

For an existing Service, saving configuration leaves running containers unchanged. Choose **Deploy** to apply your edits.

## Stop or remove a Service

Choose **Stop Service** to pause the workload and **Start Service** to resume it.

**Manage → Remove containers** discards files stored only inside containers. It keeps persistent Volumes and the Service definition. **Manage → Delete Service** also removes the definition. Resolve any listed dependencies first.

## Roll back an image

Open the Service’s **Deployments** tab and choose **Rollback**. Review the earlier image before confirming. By default, Groundplane selects the latest successful Release that served a different tag.

**Rollback keeps current settings and cannot undo database migrations.** Check that the earlier image works with your current data and configuration.
