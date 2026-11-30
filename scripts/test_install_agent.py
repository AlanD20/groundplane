"""PKG-08: unknown Agent acceptance must retain one request identity across retries."""
import os
import json
import subprocess
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import controller_update
import install_agent
from test_controller_update import Transport, TASK

IMAGE = "ghcr.io/aland20/groundplane-agent@sha256:" + "a" * 64
IMAGE_ID = "sha256:" + "c" * 64
AGENT = "agt_01ARZ3NDEKTSV4RRFFQ69G5FAV"
INVENTORY = (200, {"items": [{"id": AGENT, "status": "healthy"}]})

TEST_CA = b"""-----BEGIN CERTIFICATE-----
MIIBPzCB8qADAgECAhR6UBwZuPSqWbUe593MbtcqHfu4ejAFBgMrZXAwHjEcMBoG
A1UEAwwTR3JvdW5kcGxhbmUtdGVzdC1DQTAeFw0yNjExMjkyMTA4NTdaFw0zNjEx
MjYyMTA4NTdaMB4xHDAaBgNVBAMME0dyb3VuZHBsYW5lLXRlc3QtQ0EwKjAFBgMr
ZXADIQBVb1+P9ik6RoLkxAHdcGUUC9R3rdwev/WRdqPFORUw3KNCMEAwHQYDVR0O
BBYEFMm77PClztT+l2w4yplhFINyq6AtMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0P
AQH/BAQDAgIEMAUGAytlcANBACZUmR0/78nQnmuB1NN6Ae8IMOblYXY24xD0fXi6
aoiTutJEKarKt2jyzc72/hLXLsZX5SWoZszPEIWKlyQb/wQ=
-----END CERTIFICATE-----
"""
TEST_LEAF = b"""-----BEGIN CERTIFICATE-----
MIIBMDCB46ADAgECAhQwaQsZuL4vRd39N6qXIEK5tIPHmzAFBgMrZXAwIDEeMBwG
A1UEAwwVR3JvdW5kcGxhbmUtdGVzdC1sZWFmMB4XDTI2MTEyOTIxMDg1N1oXDTM2
MTEyNjIxMDg1N1owIDEeMBwGA1UEAwwVR3JvdW5kcGxhbmUtdGVzdC1sZWFmMCow
BQYDK2VwAyEA0xzJwdhqHBaYXN/SZHa3spgTQAdbCb3ilb4I8N1L2/qjLzAtMB0G
A1UdDgQWBBSD0P/Y0guXVS2kXF7fjsNdSd2xUTAMBgNVHRMBAf8EAjAAMAUGAytl
cANBAK/YChs4So2z1pBuFvN9gQgQ81JNX3pcOfKQYGB5RqxFok1XOToc86DTTX6p
U9acaknPcvtYPMurUHCQvlmiTgU=
-----END CERTIFICATE-----
"""


class RemoteGitRegistrySetupTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.config, self.state, self.certs = root / "config", root / "state", root / "docker" / "certs.d"
        self.owned = self.state / "remote-git-registry"
        self.authority = self.certs / install_agent.REMOTE_GIT_AUTHORITY
        self.ca = root / "input.pem"
        self.ca.write_bytes(TEST_CA)
        self.config.mkdir(mode=0o700)
        self.state.mkdir(mode=0o700)
        (self.config / "agent.yaml").write_text("agent_id: " + AGENT)
        (self.config / "agent.yaml.remote-agent.yaml").write_text("generation: 1")
        self.enterContext(patch.multiple(install_agent, REMOTE_STATE=self.state,
                                         REMOTE_GIT_STATE=self.owned, DOCKER_CERTS_DIR=self.certs))
        self.docker = self.enterContext(patch.object(install_agent, "remote_docker"))

    def provision(self):
        install_agent.install_remote_git_registry(self.config, "10.90.0.8", self.ca)
        self.docker.assert_not_called()

    def test_gateway_matches_the_controller_private_ipv4_boundary(self):
        for gateway in ("10.90.0.8", "172.16.0.2", "192.168.0.2", "100.70.0.1"):
            with self.subTest(gateway=gateway):
                self.assertEqual(install_agent.remote_registry_gateway(gateway), gateway)
        for gateway in ("100.128.0.1", "127.0.0.1", "169.254.1.1", "0.0.0.0", "fd00::8", "10.90.0.08"):
            with self.subTest(gateway=gateway):
                with self.assertRaisesRegex(ValueError, "RFC1918 or Tailscale IPv4"):
                    install_agent.remote_registry_gateway(gateway)

    def test_provision_is_repeatable_without_changing_agent_selection(self):
        self.provision()
        self.assertEqual(self.authority.readlink(), self.owned / "current")
        self.assertFalse(self.authority.exists())
        companion = self.config / install_agent.REMOTE_GIT_COMPANION
        self.assertEqual(companion.read_text(), 'gateway_address: "10.90.0.8"\n'
                         'ca_certificate: "/run/groundplane/remote-agent/remote-git-registry-ca.pem"\n')
        inode = companion.stat().st_ino
        interrupted = self.config / f".{companion.name}.next"
        os.link(companion, interrupted)  # Simulate interruption after publication.
        selected = self.owned / ("credentials-" + "a" * 64)
        selected.mkdir(mode=0o700)
        for name in ("client.cert", "client.key", "ca.crt"):
            path = selected / name
            path.write_bytes(b"owned")
            path.chmod(0o600)
        (self.owned / "current").symlink_to(selected.name)
        self.provision()
        self.assertEqual(companion.stat().st_ino, inode)
        self.assertFalse(interrupted.exists())
        self.assertEqual((self.owned / "current").readlink(), Path(selected.name))

    def test_foreign_authority_or_selection_is_preserved(self):
        self.certs.mkdir(parents=True)
        self.authority.symlink_to("/elsewhere")
        with self.assertRaisesRegex(ValueError, "different owner or trust path"):
            self.provision()
        self.assertEqual(self.authority.readlink(), Path("/elsewhere"))
        self.authority.unlink()
        self.provision()
        (self.owned / "current").symlink_to("/elsewhere")
        with self.assertRaisesRegex(ValueError, "does not target an owned credential directory"):
            self.provision()
        self.assertEqual((self.owned / "current").readlink(), Path("/elsewhere"))

    def test_invalid_ca_and_failed_publication_leave_opt_in_disabled(self):
        self.ca.write_bytes(TEST_LEAF)
        with self.assertRaisesRegex(ValueError, "requires distinct CA certificates"):
            self.provision()
        self.assertFalse(self.certs.exists())
        self.ca.write_bytes(TEST_CA)
        write = install_agent.remote_registry_write

        def fail_companion(config, name, data):
            if name == install_agent.REMOTE_GIT_COMPANION:
                raise OSError("policy publication failed")
            write(config, name, data)

        with patch.object(install_agent, "remote_registry_write", side_effect=fail_companion):
            with self.assertRaisesRegex(OSError, "policy publication failed"):
                self.provision()
        self.assertFalse(self.authority.is_symlink())
        self.assertFalse((self.config / install_agent.REMOTE_GIT_CA).exists())
        self.assertFalse((self.config / install_agent.REMOTE_GIT_COMPANION).exists())
        self.provision()


class AgentInstallationTests(unittest.TestCase):
    def test_remote_validation_requires_exact_signed_enrollment_evidence(self):
        identity = {"host_id": "host_01ARZ3NDEKTSV4RRFFQ69G5FAV", "agent_id": AGENT, "generation": 2}
        evidence = {"identity": {**identity, "generation": 1}, "volume_root": "/var/lib/groundplane/vol"}
        with patch.object(install_agent, "remote_docker", return_value=json.dumps(evidence).encode()) as docker:
            with self.assertRaisesRegex(ValueError, "does not match the requested enrollment"):
                install_agent.remote_validate(IMAGE, Path("/etc/groundplane/remote-agent"), identity)
            command = docker.call_args.args
            self.assertIn(("--network", "none"), tuple(zip(command, command[1:])))
            self.assertIn("--read-only", command)
            state = install_agent.REMOTE_STATE
            self.assertIn(("--mount", install_agent.remote_mount(state, state, True)), tuple(zip(command, command[1:])))
            self.assertNotIn(install_agent.REMOTE_DOCKER_SOCKET, " ".join(command))

    def test_opt_in_private_origin_policy_is_verified_inside_the_read_only_state_mount(self):
        identity = {"host_id": "host_01ARZ3NDEKTSV4RRFFQ69G5FAV", "agent_id": AGENT, "generation": 1}
        evidence = {"identity": identity, "volume_root": "/var/lib/groundplane/vol", "private_origin": True}
        state = install_agent.REMOTE_PRIVATE_ORIGIN
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)
            (config / install_agent.PRIVATE_ORIGIN_COMPANION).write_text(f"image: {IMAGE}")
            with patch.object(install_agent, "remote_private_directory", side_effect=lambda path: path) as protected, \
                    patch.object(install_agent, "remote_docker", return_value=json.dumps(evidence).encode()) as docker:
                self.assertEqual(install_agent.remote_validate(IMAGE, config, identity), Path(evidence["volume_root"]))
                protected.assert_any_call(state)
                protected.assert_any_call(state / identity["host_id"])
                command = docker.call_args.args
                parent = install_agent.REMOTE_STATE
                self.assertIn(("--mount", install_agent.remote_mount(parent, parent, True)), tuple(zip(command, command[1:])))
                self.assertEqual(command.count("--mount"), 2)
                self.assertNotIn(install_agent.REMOTE_DOCKER_SOCKET, " ".join(command))
                del evidence["private_origin"]
                docker.return_value = json.dumps(evidence).encode()
                with self.assertRaisesRegex(ValueError, "private origin verification did not match"):
                    install_agent.remote_validate(IMAGE, config, identity)

    def test_remote_install_refuses_foreign_named_container(self):
        identity = {"host_id": "host_01ARZ3NDEKTSV4RRFFQ69G5FAV", "agent_id": AGENT, "generation": 1}
        foreign = {"Name": "/groundplane-agent", "Config": {"Image": "foreign"}, "HostConfig": {}, "Mounts": []}
        with patch.object(install_agent, "remote_container_ids", side_effect=[["b" * 64], [], []]), \
                patch.object(install_agent, "remote_inspect", return_value=foreign), \
                patch.object(install_agent, "remote_create") as create:
            with self.assertRaisesRegex(ValueError, "Existing Agent has different ownership"):
                install_agent.remote_select_runtime(IMAGE, IMAGE_ID, identity, [], recover=True)
            create.assert_not_called()

    def test_only_recovery_reuses_exited_runtime_and_requires_its_exact_image(self):
        identity = {"host_id": "host_01ARZ3NDEKTSV4RRFFQ69G5FAV", "agent_id": AGENT, "generation": 1}
        container_id = "b" * 64
        existing = {
            "Name": "/groundplane-agent", "Image": IMAGE_ID,
            "Config": {
                "Image": IMAGE, "User": "0:0", "Entrypoint": ["/usr/local/bin/groundplane-agent"],
                "Labels": install_agent.remote_labels(identity),
                "Env": [install_agent.remote_identity_environment(identity), f"GROUNDPLANE_AGENT_IMAGE={IMAGE}",
                        f"GROUNDPLANE_AGENT_CONFIG={install_agent.REMOTE_CONFIG / 'agent.yaml'}"],
            },
            "HostConfig": {"Privileged": False, "NetworkMode": "host", "RestartPolicy": {"Name": "unless-stopped"}},
            "Mounts": [], "State": {"Status": "exited"},
        }
        with patch.object(install_agent, "remote_runtime_id", return_value=container_id), \
                patch.object(install_agent, "remote_inspect", return_value=existing), \
                patch.object(install_agent, "remote_create") as create:
            with self.assertRaisesRegex(ValueError, "cannot be resumed safely"):
                install_agent.remote_select_runtime(IMAGE, IMAGE_ID, identity, [], recover=False)
            self.assertEqual(install_agent.remote_select_runtime(IMAGE, IMAGE_ID, identity, [], recover=True),
                             (container_id, "exited"))
            existing["Image"] = "sha256:" + "d" * 64
            with self.assertRaisesRegex(ValueError, "different ownership, image, or configuration"):
                install_agent.remote_select_runtime(IMAGE, IMAGE_ID, identity, [], recover=True)
            create.assert_not_called()

    # IMG-05: names must come from the selected artifact, including independent
    # Agent and Runner versions, rather than the installing Controller's version.
    def test_selected_artifact_tags_are_retained(self):
        cases = [
            ("ghcr.io/aland20/groundplane-agent", {"com.groundplane.source-kind": "release", "org.opencontainers.image.version": "agent/v0.0.1"}, "v0.0.1"),
            ("ghcr.io/aland20/groundplane-runner", {"com.groundplane.source-kind": "release", "com.groundplane.version": "0.0.2", "org.opencontainers.image.version": "2.337.0"}, "v0.0.2"),
            ("ghcr.io/aland20/groundplane-postgres16-tools", {"com.groundplane.image-tag": "v0.0.1"}, "v0.0.1"),
            ("ghcr.io/aland20/groundplane-agent", {"com.groundplane.source-kind": "source_ref", "org.opencontainers.image.revision": "a" * 40}, "a" * 40),
        ]
        for repository, labels, tag in cases:
            labels["org.opencontainers.image.source"] = "https://github.com/AlanD20/groundplane"
            image = repository + "@sha256:" + "b" * 64
            with self.subTest(repository=repository), \
                    patch.object(install_agent.subprocess, "check_output", return_value=json.dumps([{"Config": {"Labels": labels}}])), \
                    patch.object(install_agent.subprocess, "run") as run:
                install_agent.preserve_image_tag(image, replace=True)
                run.assert_called_once_with(["docker", "tag", image, repository + ":" + tag], check=True, timeout=30)
        image = "docker.io/library/postgres:16-alpine@sha256:" + "c" * 64
        with patch.object(install_agent.subprocess, "run") as run:
            install_agent.preserve_image_tag(image, replace=True)
            run.assert_called_once_with(["docker", "tag", image, "docker.io/library/postgres:16-alpine"], check=True, timeout=30)
        with patch.object(install_agent.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            install_agent.preserve_image_tag(image)
            run.assert_called_once_with(["docker", "image", "inspect", "docker.io/library/postgres:16-alpine"], capture_output=True, text=True, timeout=30)
        with patch.object(install_agent.subprocess, "check_output", return_value="[{}]"), \
                patch.object(install_agent.subprocess, "run") as run:
            install_agent.preserve_image_tag(IMAGE)
            run.assert_not_called()

    # PKG-08: ref-built Agents use managed credentials; public pulls must not
    # silently adopt GP's credential selection or overwrite global Docker state.
    def test_pull_selects_credentials_only_for_managed_registry(self):
        for authority in ("localhost:5000", "registry.groundplane.internal:5000", "ghcr.io", "localhost:5000.evil.example"):
            with self.subTest(authority=authority), patch.object(install_agent.subprocess, "run") as run, \
                    patch.object(install_agent.subprocess, "check_output", return_value="[{}]"):
                image = authority + "/groundplane-agent@sha256:" + "a" * 64
                install_agent.pull_image(image)
                command = ["docker"]
                if authority in {"localhost:5000", "registry.groundplane.internal:5000"}:
                    command += ["--config", "/etc/groundplane/registry/client"]
                run.assert_called_once_with([*command, "pull", image], check=True, timeout=600)

    def test_lost_acceptance_reuses_key_and_blocks_a_different_image(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = Transport([INVENTORY, OSError("connection lost after acceptance")])
            retry = Transport([INVENTORY, (202, {"task_id": TASK}),
                               (200, {"task": {"id": TASK, "resource_kind": "agent", "status": "succeeded"}})])
            other = Transport([INVENTORY])
            with patch.object(install_agent, "Path", return_value=root), \
                    patch.object(install_agent, "Receipt", side_effect=lambda *_: controller_update.Receipt(root, os.geteuid())), \
                    patch.object(install_agent, "pull_image"), \
                    patch.object(install_agent, "preserve_image_tag"), \
                    patch.object(install_agent, "current_image", return_value="old-image"), \
                    patch.object(install_agent, "Transport", return_value=first):
                with self.assertRaises(OSError):
                    install_agent.install(IMAGE)
                with patch.object(install_agent, "Transport", return_value=other):
                    with self.assertRaisesRegex(ValueError, "unresolved acceptance"):
                        install_agent.install("ghcr.io/aland20/groundplane-agent@sha256:" + "b" * 64)
                self.assertEqual(len(other.calls), 1)
                with patch.object(install_agent, "Transport", return_value=retry), \
                        patch.object(install_agent, "current_image", return_value=IMAGE):
                    install_agent.install(IMAGE)
            self.assertEqual(first.calls[1], retry.calls[1])
            self.assertEqual(retry.calls[1][2], {"image": IMAGE})
            receipt = controller_update.Receipt(root, os.geteuid())
            try:
                self.assertEqual(receipt.read()["status"], "succeeded")
            finally:
                receipt.close()
