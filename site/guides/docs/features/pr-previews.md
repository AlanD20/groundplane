# Pull request previews

Give each eligible pull request a temporary Environment and a public HTTPS address. Forks are excluded. Test the full setup and cleanup with a trusted repository before relying on previews.

## Set up the Project

1. Prepare a [scoped Runner](runners.md), a protected GitHub workflow and [public ingress](components.md). Point DNS for the preview subdomains at the Host.
2. Open **PR previews → Configure previews** in the Project. Choose the repository, base branch and hostname suffix.
3. Enter a dedicated IPv4 network pool. Allow one /28 subnet per active preview, including those still closing.
4. Select the reviewed workflow commit, build settings, Runner and runtime preset. Select **Review policy**, check the resolved repository and limits, then choose **Apply reviewed policy**.

**Preview code can read any secrets you assign to it.** Use only preview-specific credentials. Leave allowed secret names empty if the application needs none.

## Open a preview

Under **Inspect a pull request**, enter the PR number. Check the head commit and follow the linked Tasks. The URL appears after the Release is serving and the hostname passes verification.

## Retire previews

Closing or merging the PR starts cleanup. **Disabling the policy retires all its previews.** Check the cleanup Tasks if a network allocation remains occupied.
