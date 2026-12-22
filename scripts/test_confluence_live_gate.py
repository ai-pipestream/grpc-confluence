"""Offline regression checks: python3 scripts/test_confluence_live_gate.py.

Runs the workflow's actual shell blocks with synthetic credentials/XML only.
Uses the Python standard library; never starts Gradle or contacts a service.
"""
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = (ROOT / ".github/workflows/ci.yml").read_text()
KEYS = ['CONFLUENCE_EMAIL', 'CONFLUENCE_API_TOKEN']


def run_block(step_name, job=None):
    text = WORKFLOW if job is None else WORKFLOW.split("\n  " + job + ":\n", 1)[1]
    tail = text.split("      - name: " + step_name + "\n", 1)[1]
    block = tail.split("        run: |\n", 1)[1]
    lines = []
    for line in block.splitlines():
        if line.strip() and not line.startswith("          "):
            break
        lines.append(line)
    return textwrap.dedent("\n".join(lines))


def evaluate(expression, inputs, secrets):
    """The value of a ${{ }} expression built from inputs, secrets, literals, !, && and ||."""
    def term(text):
        if text.startswith("!"):
            return not term(text[1:])
        if text == "always()":
            return True
        if text.startswith("'") and text.endswith("'"):
            return text[1:-1]
        context, name = text.split(".")
        return {"inputs": inputs, "secrets": secrets}[context].get(name, "")

    value = ""
    for alternative in expression.split(" || "):
        for part in alternative.split(" && "):
            value = term(part.strip())
            if not value:
                break
        if value:
            break
    return value


def step_env(step_name, job, inputs, secrets):
    text = WORKFLOW.split("\n  " + job + ":\n", 1)[1]
    block = text.split("      - name: " + step_name + "\n", 1)[1]
    block = block.split("        env:\n", 1)[1].split("        run: |\n", 1)[0]
    env = {}
    for line in block.splitlines():
        if line.strip().startswith("#"):
            continue
        key, value = line.strip().split(": ", 1)
        if value.startswith("${{ ") and value.endswith(" }}"):
            value = evaluate(value[4:-3], inputs, secrets)
            value = str(value).lower() if isinstance(value, bool) else value
        env[key] = value.strip('"')
    return env


class LiveGateTest(unittest.TestCase):
    MAIN = {"CONFLUENCE_EMAIL": "main-email", "CONFLUENCE_API_TOKEN": "main-token"}
    MIN = {"CONFLUENCE_MIN_EMAIL": "min-email", "CONFLUENCE_MIN_API_TOKEN": "min-token"}
    GH = {"GH_CONFLUENCE_NON_ADMIN_USER": "gh-email", "GH_CONFLUENCE_NON_ADMIN_KEY": "gh-token"}

    def account(self, step, job, inputs, secrets):
        """Runs the step with its own env and a stub gradlew; the result and the account Gradle got."""
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            gradlew = folder / "gradlew"
            gradlew.write_text("#!/bin/sh\n"
                               "echo \"$CONFLUENCE_EMAIL $CONFLUENCE_API_TOKEN\" > \"$RUNNER_TEMP/account\"\n")
            gradlew.chmod(0o755)
            env = {"PATH": os.defpath, "RUNNER_TEMP": directory,
                   "GITHUB_STEP_SUMMARY": str(folder / "summary"),
                   **step_env(step, job, inputs, secrets)}
            result = subprocess.run(["bash", "-e", "-c", run_block(step, job)],
                                    cwd=folder, env=env, capture_output=True, text=True)
            account = folder / "account"
            return result, account.read_text().strip() if account.exists() else None

    def test_each_run_uses_the_account_its_inputs_name(self):
        minimal = {"live_minimal_account": True}
        token = {"live_non_admin_token": True}
        cases = [
            ("no input", {}, {**self.MAIN, **self.MIN, **self.GH}, "main-email main-token"),
            ("minimal, CONFLUENCE_MIN_*", minimal, {**self.MAIN, **self.MIN}, "min-email min-token"),
            ("minimal, both pairs", minimal, {**self.MAIN, **self.MIN, **self.GH},
             "min-email min-token"),
            ("minimal, GH_* only", minimal, {**self.MAIN, **self.GH}, "gh-email gh-token"),
            ("non-admin token", token, {**self.MAIN, **self.MIN, **self.GH}, "gh-email gh-token"),
        ]
        for step, job in [("Live Confluence write run", "live-confluence-write"),
                          ("Live Confluence coverage run", "live-confluence-coverage")]:
            for name, inputs, secrets, expected in cases:
                with self.subTest(job=job, case=name):
                    result, account = self.account(step, job, inputs, secrets)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertEqual(account, expected)

    def test_minimal_account_is_never_the_main_one(self):
        same = {**self.MAIN, "CONFLUENCE_MIN_EMAIL": "main-email", "CONFLUENCE_MIN_API_TOKEN": "t"}
        for step, job in [("Live Confluence write run", "live-confluence-write"),
                          ("Live Confluence coverage run", "live-confluence-coverage")]:
            for name, secrets in [("same address", same), ("no non-admin secrets", self.MAIN)]:
                with self.subTest(job=job, case=name):
                    result, account = self.account(step, job, {"live_minimal_account": True}, secrets)
                    self.assertEqual(result.returncode, 1)
                    self.assertIsNone(account, "Gradle must not start")

    def test_acl_recordings_are_uploaded_unless_the_run_was_non_admin(self):
        # The ACL run always signs in as the main account when live_minimal_account is set.
        job = WORKFLOW.split("\n  live-confluence-acl:\n", 1)[1]
        step = job.split("      - uses: actions/upload-artifact@v7\n        if: ${{ ", 1)[1]
        self.assertIn("name: confluence-acl-recordings", step.split("      - ", 1)[0])
        condition = step.split(" }}\n", 1)[0]
        self.assertTrue(evaluate(condition, {}, {}))
        self.assertTrue(evaluate(condition, {"live_minimal_account": True}, {}))
        self.assertFalse(evaluate(condition, {"live_non_admin_token": True}, {}))

    def test_the_admin_only_steps_must_be_refused_when_the_run_is_non_admin(self):
        def value(step, job, inputs):
            return step_env(step, job, inputs, {**self.MAIN, **self.GH})["CONFLUENCE_LIVE_NON_ADMIN"]

        write = ("Live Confluence write run", "live-confluence-write")
        self.assertEqual(value(*write, {}), "")
        self.assertEqual(value(*write, {"live_non_admin_token": True}), "1")
        self.assertEqual(value(*write, {"live_minimal_account": True}), "1")
        # The ACL run signs in as the main account when live_minimal_account is set.
        acl = ("Live Confluence ACL run", "live-confluence-acl")
        self.assertEqual(value(*acl, {}), "")
        self.assertEqual(value(*acl, {"live_non_admin_token": True}), "1")
        self.assertEqual(value(*acl, {"live_minimal_account": True}), "")

    def preflight(self, values, required, expected_code, ready):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            env = {"PATH": os.defpath, "GITHUB_OUTPUT": str(folder / "output"),
                   "GITHUB_STEP_SUMMARY": str(folder / "summary"),
                   "REQUIRE_LIVE": str(required).lower(), **dict(zip(KEYS, values))}
            result = subprocess.run(
                ["bash", "-e", "-c", run_block("Check live credentials without printing them")],
                env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, expected_code)
            self.assertEqual((folder / "output").read_text().strip(), "ready=" + ready)
            summary = (folder / "summary").read_text() if (folder / "summary").exists() else ""
            output = result.stdout + result.stderr + summary
            self.assertNotIn("synthetic-secret", output)
            if ready == "false":
                self.assertIn("FAILED" if required else "SKIPPED", summary)
                self.assertIn("no live evidence", summary)

    def test_both_non_admin_inputs_are_refused(self):
        # The step picks the origin for one account; live_minimal_account names another.
        for job in ["live-confluence", "live-confluence-write", "live-confluence-acl",
                    "live-confluence-coverage"]:
            with self.subTest(job=job), tempfile.TemporaryDirectory() as directory:
                folder = Path(directory)
                curl = folder / "curl"
                curl.write_text("#!/bin/sh\ntouch \"$CURL_CALLED\"\nexit 1\n")
                curl.chmod(0o755)
                env = {"PATH": directory + os.pathsep + os.defpath,
                       "GITHUB_ENV": str(folder / "env"), "CURL_CALLED": str(folder / "called"),
                       "CONFLUENCE_BASE_URL": "https://example.invalid/wiki",
                       "SCOPED_EMAIL": "synthetic-email", "SCOPED_TOKEN": "synthetic-secret",
                       "MINIMAL_ACCOUNT": "true"}
                result = subprocess.run(
                    ["bash", "-e", "-c", run_block("Pick where the non-admin token is served", job)],
                    env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 1)
                self.assertIn("live_non_admin_token and live_minimal_account", result.stdout)
                self.assertFalse((folder / "called").exists(), "no request before the refusal")

    def test_missing_optional(self):
        self.preflight([""] * len(KEYS), False, 0, "false")

    def test_missing_required(self):
        self.preflight([""] * len(KEYS), True, 1, "false")

    def test_each_credential_required(self):
        for key in range(len(KEYS)):
            with self.subTest(key=KEYS[key]):
                values = ["synthetic-secret"] * len(KEYS)
                values[key] = ""
                self.preflight(values, True, 1, "false")

    def test_whitespace_optional(self):
        self.preflight([" \t\n"] * len(KEYS), False, 0, "false")

    def test_whitespace_required(self):
        self.preflight([" \t\n"] * len(KEYS), True, 1, "false")

    def test_present_optional(self):
        self.preflight(["synthetic-secret"] * len(KEYS), False, 0, "true")

    def test_present_required(self):
        self.preflight(["synthetic-secret"] * len(KEYS), True, 0, "true")

    def evidence(self, xml, success):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            report = folder / ("grpc-confluence-service/build/test-results/liveSmokeTest/"
                               "TEST-ai.pipestream.confluence.ConfluenceLiveSmokeIT.xml")
            if xml is not None:
                report.parent.mkdir(parents=True)
                report.write_text(xml)
            result = subprocess.run(
                ["bash", "-e", "-c", run_block("Require executed live evidence")],
                cwd=folder, env={"PATH": os.defpath, "GITHUB_STEP_SUMMARY": str(folder / "summary")},
                capture_output=True, text=True)
            self.assertEqual(result.returncode == 0, success, result.stderr)
            self.assertEqual((folder / "summary").exists(), success)

    def test_xml_missing(self):
        self.evidence(None, False)

    def test_xml_empty(self):
        self.evidence("<testsuite/>", False)

    def test_xml_skipped(self):
        self.evidence("<testsuite><testcase><skipped/></testcase></testsuite>", False)

    def test_xml_failed(self):
        self.evidence("<testsuite><testcase><failure/></testcase></testsuite>", False)

    def test_xml_error(self):
        self.evidence("<testsuite><testcase><error/></testcase></testsuite>", False)

    def test_xml_executed(self):
        self.evidence("<testsuite><testcase/></testsuite>", True)

    def test_fork_and_dispatch_guards(self):
        for job in ("live-confluence-preflight", "live-confluence"):
            body = WORKFLOW.split(f"  {job}:\n", 1)[1].split("    steps:", 1)[0]
            self.assertIn("github.event_name != 'pull_request' || "
                          "github.event.pull_request.head.repo.full_name == github.repository", body)
        self.assertIn("inputs.require_live_confluence", WORKFLOW)
        self.assertIn("needs.live-confluence-preflight.outputs.ready == 'true'", WORKFLOW)
        self.assertIn(":liveSmokeTest --rerun-tasks", WORKFLOW)


if __name__ == "__main__":
    unittest.main(verbosity=2)
