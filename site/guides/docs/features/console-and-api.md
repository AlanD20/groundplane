# Find your way around the Console

The Console uses the same Controller as the [CLI and API](../api-cli.md). Use the header to move between workspaces and the sidebar to work on the selected resource.

## Find an application

1. Open **Workspaces → Overview** and choose a Tenant, Project and Environment. Use the breadcrumbs to switch scope.
2. In **Services**, choose a workload. **Overview** shows its current state. **Monitoring** shows resource use, and **Logs** shows recent output.
3. To return to the Environment, select its breadcrumb. On a narrow screen, choose **Open workspace navigation** to see links for the current resource.

## Change configuration and follow the result

Open **Configuration** for variables and files, **Runtime & image** for workload settings, or **Backing connections** to inspect database and other connections. Choose **Edit** beside a setting and save. An edit to a shared Entry affects every Service that uses it.

Saving records the desired configuration. Choose **Deploy** to put the changed Service configuration into use. Open the resulting **Task**, check its outcome, then confirm the Service is healthy.

## Find shared operations

Use **Infrastructure** for [Host and Agents](platform.md). Open **Operations → Tasks** for work across the installation. Within an Environment, **Delivery & recovery** groups Tasks, Deployments and [Backups & restore](backups.md). In **Operations → Settings → Console preferences**, you can change the default rows per page and how the Console confirms sensitive value reveals.
