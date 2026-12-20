# Tenants, Projects and Environments

Use a Tenant for an organization, a Project for an application and separate Environments for staging and production.

## Create an Environment

1. On the platform overview, choose **New tenant** or open an existing Tenant.
2. Choose **New project** or open the Project that owns the application.
3. Choose **New environment**. Enter a name such as `staging` and an unused network range within the installation’s Environment pool.
4. Select **Create environment** and follow the [Task](tasks-and-logs.md). When it finishes, open the Environment to [deploy an image](services-and-releases.md).

## Rename a workspace

Open its settings. Change the display name for a new label. Change the slug to update its address. Update bookmarks and commands that use the old slug. Renaming leaves workloads and data in place.

## Delete an Environment

**Deletion can permanently remove Volumes and backup objects.** Check the Project and Environment names before choosing **Delete Environment** in the Project’s Environment list.

If cleanup stops, open the original Task and review the blocker. Retry continues where cleanup stopped. Cancelling cannot recover anything already deleted.
