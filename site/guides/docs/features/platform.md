# Host, Controller and Agents

Use **Infrastructure** to check the machine that runs Groundplane and the Agents that run your workloads.

## Check the host

1. Open **Infrastructure → Host**. Check **Live status** for CPU, memory, disk and uptime. Open **Monitoring** for history.
2. Check the Controller and etcd under **Control plane**. Open **Host → Components → CoreDNS → Overview → Test DNS** to check the running resolver.
3. Open **Infrastructure → Agents** to check whether the Agent is ready to accept work. Check the Service itself to confirm it is serving.

## Add an Agent

Under **Infrastructure → Agents → Add Agent**, choose **Current host** for the Controller machine or **Register Agent** for another machine. For a remote Agent, enter its name, choose **Get install command** and run the copied command on that machine. Check **Registrations** for **Connected**. Keep the enrollment command private.

## Find or fetch an image

Open **Host → Images** to fetch an image and inspect which containers use it. Wait for the Fetch Task to succeed before deploying. For a remote Agent, select its host in **Registrations** and use **Fetch image** with the exact platform digest. Removing an unused image also removes its local tags.

## Open a shell

**Terminal** opens a root shell on the Controller host. Anyone who can reach the Console has this access. **Hide terminal** keeps the shell running. Choose **Terminate session** to end it.
