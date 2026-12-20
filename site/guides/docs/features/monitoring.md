# Monitoring

## Check whether an application is healthy

1. Open **Monitoring** in the Environment. Check the sample time and how many replicas are ready.
2. Choose **Inspect** beside a Service to see its containers, restarts and resource history.
3. If restarts are increasing, open the Service’s [Logs](tasks-and-logs.md) and check what happened around the same time.

A running container without a health check may still be unable to serve requests.

## Investigate a spike

Choose a time range and select **Fullscreen**. Hover over the chart to see the average and extremes. Click to hold an interval, then use the arrow keys to compare nearby intervals. Press Escape to dismiss the selection.

Host CPU percentages use the capacity of the whole machine. Service percentages use the configured CPU limit. If the limit is unknown, check usage in cores instead.

## Understand missing readings

A gap means no measurement was available. Check the last sample time before assuming usage fell. Storage updates once a minute, so a new Volume may take longer to appear. For a shared database, open its [Backing Service](backing-services.md) to see usage across consumers.
