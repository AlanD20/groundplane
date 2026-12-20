# Update Groundplane

## Choose what to update

Open **Platform settings → Software updates → Prepare software**. Check that the preparation workspace has at least 10 GiB free.

- Choose **Console only** for a compatible interface update. Reload the page after activation.
- Choose **Both** to update the Controller and Agent together.
- Choose **All** when the Console and API need to change together. This includes the Agent.

**Plan recovery before enabling new features.** Older versions may be unable to read records saved by the new version, even if the storage version looks unchanged.

## Prepare and apply

1. Select a published release and choose **Download release**. Preparation leaves the running software in place.
2. Wait for verification. Check the selected components and version, then choose **Review & apply**.
3. Confirm with **Apply** and follow the activation Task. If busy work blocks the update, let it finish before trying again.

## Check the result

The Console may disconnect briefly while the Controller restarts. After reconnecting, open **Latest activation** and follow the original Task. Check that your applications still serve traffic and their data is available.

If Groundplane restored the previous version, the update still shows as failed. Read the Task error before retrying. Avoid manually replacing binaries during recovery.
