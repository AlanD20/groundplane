# Tasks and logs

## Find out why a Task failed

Open the Task from its notification or the Environment’s **Delivery & recovery → Tasks**. Select the affected operation if there are several.

1. In **Steps**, expand the failed step to compare expected and actual results.
2. Search **Events** for earlier warnings. Check **Execution details** for timestamps and the attempt ID.
3. Check cleanup separately. Successful cleanup can follow a failed deployment.

## Decide whether to retry

**Retry action** repeats the recorded inputs. If you changed the configuration, start a new action to use it. **Retry cleanup** continues cleanup only.

Before retrying a migration, check which changes already took effect. Cancelling a Task cannot reverse database writes.

## Read application logs

Open **Logs** on the Service or Environment. Choose **Pause** to stop streaming or scroll up to read older lines. **Jump to latest** returns to the newest output. The Console keeps the latest 1,000 received lines. Check for credentials before sharing logs.

## Get Discord alerts

In Environment settings, edit **Task alerts → Alert delivery**. Enable Discord notifications, enter the webhook URL and choose **Save alerts**. Select **Send test** and check the delivery result. Platform alerts cover only Tasks without an Environment.
