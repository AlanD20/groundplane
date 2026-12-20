# Use the Blueprint editor

## Edit or import a draft

Open **Environment → Workloads → Blueprint** and choose **Edit Blueprint**. Start from the saved YAML or use **Import** to open YAML, a folder, ZIP or TAR as a draft. If the bundle has several YAML files, choose **Root YAML**. Select Compose layers in order and supply non-secret **Compose interpolation** values before review.

Use [Write a Blueprint](../blueprint.md) to see how to structure a new file.

## Review and apply changes

1. Choose one Service or the full Environment under **Apply scope**. Use full scope for changes to shared resources.
2. Choose **Review Environment changes** or the review button for your Service. Compare **Current** and **Proposed** YAML values and check the list of resource changes. For a bundle, the side-by-side comparison shows the root file and validation uses the full bundle.
3. Confirm Apply and follow its Task. A full Apply can remove resources left out of the draft. Check removals and any deployment interruption before confirming.

From a Service's **Overview → View Blueprint**, **Edit Service Blueprint** limits changes to that Service. From a PostgreSQL 16 Backing Service, **View Blueprint** reviews changes to the existing instance's runtime.

## Keep or refresh a draft

Use **Export** to save the **Local draft** or **Saved Blueprint**. Use ZIP or TAR when you need draft companion files. Save a copy of your work before confirming **Refresh**, which reloads saved settings and discards local changes.
