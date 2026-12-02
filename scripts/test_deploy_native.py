"""Rationale: guarded updates and fresh installs cannot bypass recovery authority."""
from pathlib import Path
import os
import re
import subprocess
import tempfile
import unittest

import deploy


class NativeDeployBranchTest(unittest.TestCase):
    def test_fresh_agent_lifecycle_runs_only_when_requested(self):
        agent_phase = (Path(deploy.REPOSITORY_ROOT) / "scripts" / "deployment" / "agent.sh").read_text()
        fixture = r'''
set -eu
controller_only=$1
complete_bootstrap() { echo "Controller: active"; }
groundplane() {
    case "$*" in
        *"agent list") echo '{"items":[]}' ;;
        *"agent join") printf '{\n  "task_id": "task-fixture"\n}\n' ;;
        *"task show task-fixture") echo '{"task":{"id":"task-fixture","resource_kind":"agent","status":"succeeded"}}' ;;
        *) exit 91 ;;
    esac
}
'''
        for controller_only, expected in (("0", "Agent task: task-fixture completed"), ("1", "Local Agent: not joined")):
            with self.subTest(controller_only=controller_only):
                result = subprocess.run(["sh", "-c", fixture + agent_phase.replace("/usr/local/bin/groundplane",
                                                                                 "groundplane"), "--", controller_only],
                                        capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(expected, result.stdout)
                self.assertIn("Controller: active", result.stdout)
                if controller_only == "1":
                    self.assertNotIn("task-fixture", result.stdout)

    # QA: HOST-02; extracted installer on local paths, not a bootable installation.
    # Rationale: both installed executable and predecessor guard must retain exact
    # candidate bytes without writable permissions.
    def test_bootstrap_installs_immutable_controller_and_guard_bytes(self):
        parent = Path(__file__).resolve().parents[1] / ".tmp" / "test-deploy-native"
        parent.mkdir(mode=0o700, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=parent) as temporary:
            root = Path(temporary)
            bundle, binaries = root / "bundle", root / "binaries"
            bundle.mkdir(mode=0o700)
            binaries.mkdir(mode=0o755)
            (bundle / "controller").write_bytes(b"immutable predecessor")
            start = re.search(r'install -Dm[0-7]+ "\$deploy_dir/controller"', deploy.REMOTE_INSTALL).start()
            end = deploy.REMOTE_INSTALL.index('install -Dm755 "$deploy_dir/groundplane"', start)
            script = deploy.REMOTE_INSTALL[start:end].replace("/usr/local/libexec/groundplane/", str(binaries) + "/")
            result = subprocess.run(["sh", "-c", 'set -eu\ndeploy_dir=$1\n' + script, "--", str(bundle)],
                                    text=True, capture_output=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            for name in ("controller", "controller-recovery"):
                self.assertEqual((binaries / name).read_bytes(), b"immutable predecessor")
                self.assertEqual((binaries / name).stat().st_mode & 0o777, 0o500)

    def run_branch(self, *, stage_only=False, update_status=0,
                   activate_status=0, matching_cli=False, candidate_missing=False,
                   mode="native", existing_controller=False, active_controller=False):
        parent = Path(__file__).resolve().parents[1] / ".tmp" / "test-deploy-native"
        parent.mkdir(mode=0o700, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        bundle = root / "groundplane-deploy-0123456789abcdef0123456789abcdef"
        bundle.mkdir(mode=0o700)
        if not candidate_missing:
            (bundle / "groundplane").write_bytes(b"new CLI")
        cli_target = root / "installed-groundplane"
        cli_target.write_bytes(b"new CLI" if matching_cli else b"old CLI")
        cli_target.chmod(0o755)
        original_cli_inode = cli_target.stat().st_ino
        controller = root / "controller"
        if existing_controller:
            controller.write_bytes(b"unguarded Controller")
        finish = re.search(r"(?ms)^finish\(\) \{\n.*?^\}\n", deploy.REMOTE_INSTALL).group(0)
        start = deploy.REMOTE_INSTALL.index("deployment_mode=$(python3")
        end = deploy.REMOTE_INSTALL.index("runner_ref=$(publish_image", start)
        branch = deploy.REMOTE_INSTALL[start:end]
        branch = branch.replace("sync -f /usr/local/bin", f"sync -f {root}")
        branch = branch.replace("/usr/local/bin/groundplane", str(cli_target))
        branch = branch.replace("/usr/local/libexec/groundplane/controller", str(controller))
        branch = branch.replace("'0:1:755'", f"'{os.geteuid()}:1:755'")
        branch = branch.replace(" -o root -g root", "")
        script = "\n".join([
            "set -eu", "deploy_dir=$1", "calls=$2",
            "deploy_id=0123456789abcdef0123456789abcdef", "source_agent_image=agent",
            "rollback=0", "retain_recovery=0", 'cli_stage=""', "cli_activation_pending=0",
            f"stage_only={int(stage_only)}",
            "publish_image() { echo pinned-agent; }",
            f'systemctl() {{ return {0 if active_controller else 1}; }}',
            f'mv() {{ if test {activate_status} -ne 0; then return {activate_status}; fi; command mv "$@"; }}',
            'python3() {',
            '  printf "%s\\n" "$*" >> "$calls"',
            '  case "$1" in',
            f'    */controller_bootstrap.py) echo {mode} ;;',
            '    */controller_release.py) echo sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa ;;',
            f'    */controller_update.py) return {update_status} ;;',
            '    *) exit 91 ;;',
            '  esac',
            '}',
            finish, "trap finish EXIT HUP INT TERM", branch,
            'echo "fresh installation branch reached" >&2', "exit 92",
        ])
        calls = root / "calls"
        result = subprocess.run(["sh", "-c", script, "--", str(bundle), str(calls)],
                                capture_output=True, text=True, check=False)
        return result, bundle, calls.read_text(), cli_target, original_cli_inode

    # QA: UP-01; real installer branch with fake helpers, not native activation.
    # Rationale: native updates must use the protected Task, never SSH overwrite.
    def test_success_uses_native_task_without_legacy_fallthrough(self):
        result, bundle, calls, cli, _ = self.run_branch()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("controller_update.py sha256:", calls)
        self.assertIn("groundplane-deploy-0123456789abcdef0123456789abcdef", calls)
        self.assertEqual(cli.read_bytes(), b"new CLI")
        self.assertFalse(bundle.exists())

    # QA: UP-01; installer branch only, not running Controller state.
    # Rationale: staging may select immutable input but must not start activation.
    def test_stage_only_never_activates(self):
        result, bundle, calls, cli, _ = self.run_branch(stage_only=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("controller_update.py", calls)
        self.assertEqual(cli.read_bytes(), b"old CLI")
        self.assertFalse(bundle.exists())

    # QA: UP-07, UP-11; installer response handling, not product recovery.
    # Rationale: failed/uncertain native work retains evidence without SSH rollback.
    def test_unknown_or_failed_task_retains_bundle_and_never_rolls_back(self):
        for status in (1, 2):
            with self.subTest(status=status):
                result, bundle, calls, cli, _ = self.run_branch(update_status=status)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertTrue(bundle.exists())
                self.assertIn("no SSH rollback attempted", result.stderr)
                self.assertNotIn("remove-empty", calls)
                self.assertEqual(cli.read_bytes(), b"old CLI")

    # QA: PKG-02; local installer effects, not a running native update.
    # Rationale: an incomplete post-Task CLI activation must not report a
    # successful installation or destroy the previous working CLI.
    def test_cli_activation_failure_retains_candidate_and_old_cli(self):
        result, bundle, calls, cli, _ = self.run_branch(activate_status=95)
        self.assertEqual(result.returncode, 95, result.stderr)
        self.assertIn("controller_update.py sha256:", calls)
        self.assertIn("CLI activation did not", result.stderr)
        self.assertTrue(bundle.exists())
        self.assertEqual(cli.read_bytes(), b"old CLI")

    # QA: PKG-02; refusal before the protected Controller operation.
    # Rationale: a missing CLI candidate must not produce a successful
    # Controller Task followed by a permanently stale local CLI.
    def test_missing_cli_candidate_refuses_before_controller_update(self):
        result, bundle, calls, cli, _ = self.run_branch(candidate_missing=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("controller_update.py", calls)
        self.assertEqual(cli.read_bytes(), b"old CLI")

    # QA: PKG-02; exact reapplication should not churn a matching CLI inode.
    def test_matching_cli_is_not_replaced(self):
        result, bundle, calls, cli, original_inode = self.run_branch(matching_cli=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(cli.read_bytes(), b"new CLI")
        self.assertEqual(cli.stat().st_ino, original_inode)
        self.assertIn("controller_update.py sha256:", calls)

    # QA: UP-03; installer admission only, not host discovery.
    # Rationale: existing unguarded binaries or processes must never be adopted
    # through the fresh-install path, even if no recovery layout exists.
    def test_unguarded_installation_is_rejected_without_activation(self):
        for state in ({"existing_controller": True}, {"active_controller": True}):
            with self.subTest(state=state):
                result, bundle, calls, cli, _ = self.run_branch(mode="bootstrap", **state)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("refusing unguarded replacement", result.stderr)
                self.assertNotIn("controller_release.py", calls)
                self.assertNotIn("controller_update.py", calls)
                self.assertEqual(cli.read_bytes(), b"old CLI")
                self.assertFalse(bundle.exists())


if __name__ == "__main__":
    unittest.main()
