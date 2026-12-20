# GitHub deployment and Runners

## Choose a build method

Connect a GitHub App under **Integrations → GitHub**. Open the Service’s **GitHub deployment → Configure deployment**.

- Choose **Groundplane managed build** to build a Dockerfile directly from a repository branch.
- Choose **GitHub Actions workflow** to use a reviewed workflow with a verified, scoped Runner.

**Run only trusted workflows.** A self-hosted Runner keeps its build cache between jobs.

## Register a Runner

1. In the Tenant, Project or Environment that will own it, open **Runners → Create Runner**.
2. Enter a slug and GitHub repository or organization URL. Keep **Default** for a repository. For an organization, enter the exact name of an existing Runner group.
3. Choose CPU and memory limits carefully. Changing them requires replacing the Runner.
4. Get a fresh registration token from GitHub settings, paste it into the form and select **Create Runner**.

## Check the connection

Open the registered Runner and select **Test connections**. Check the separate results for GitHub, Docker, the Groundplane API and the registry.

If registration failed and the Runner is listed, use its **Retry** action with a fresh token. Removing a Runner leaves its GitHub registration in place. Remove that registration separately in GitHub.
