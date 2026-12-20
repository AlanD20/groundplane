# Install and update Groundplane

Use a systemd host running Ubuntu 24.04, Ubuntu 26.04 or Debian 13 on native amd64 or arm64. Allow at least 2 GiB free for the release installer and additional space for workloads.

## Install and connect

Run the installer from a source you trust. It runs as root.

```sh
curl -fsSL https://gp.aland20.com/install.sh | sudo bash
```

On the host, open `http://127.0.0.1:8080` or run `groundplane host show`. To reach that address from a workstation, keep this SSH tunnel open and visit `http://127.0.0.1:18080` there.

```sh
ssh -N -L 18080:127.0.0.1:8080 user@your-host
```

Keep the Console and API private. Access gives operators a root shell.

## Install the standalone CLI

On Linux amd64 or arm64, install `curl`, `jq` and `flock`, then run this in the directory where you want the executable.

```sh
curl -fsSL https://gp.aland20.com/install-cli.sh | sh
./groundplane version
```

## Update an installation

In **Operations → Settings → Software updates**, choose **Prepare software**. Select the components and release, then open the preparation and choose **Review & apply**. Follow the update Task and check **Installed software** afterward. The Console may briefly disconnect during Controller replacement.

## Inspect a reset

**Uninstall permanently deletes Groundplane workloads, local data, Secrets and history on the host.** Preview the resources it selects, then back up any data you need before authorizing removal.

```sh
curl -fsSL https://gp.aland20.com/uninstall.sh | sudo bash -s -- --dry-run
```
