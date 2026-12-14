"""Exercise the per-database Go test runner against a fake go command."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "go-test-databases.py"
PG, MG = "RUNLOOM_TEST_POSTGRES_URL", "RUNLOOM_TEST_MONGODB_URL"

# Prints the scenario's events for whichever database URL is set and records the
# database variables it saw.
FAKE_GO = """#!/usr/bin/env python3
import json, os, sys
scenario = json.load(open(os.environ["FAKE_GO_SCENARIO"]))
seen = {k: os.environ[k] for k in ("RUNLOOM_TEST_POSTGRES_URL", "RUNLOOM_TEST_MONGODB_URL") if k in os.environ}
with open(os.environ["FAKE_GO_LOG"], "a") as log:
    log.write(json.dumps({"args": sys.argv[1:], "env": seen}) + "\\n")
driver = "postgres" if "RUNLOOM_TEST_POSTGRES_URL" in seen else "mongodb"
for event in scenario[driver]["events"]:
    print(json.dumps(event), flush=True)
if scenario[driver].get("killed"):
    os.kill(os.getpid(), 9)
sys.exit(scenario[driver].get("exit", 0))
"""


def test_events(package, test, action, *lines):
    events = [{"Action": "run", "Package": package, "Test": test},
              {"Action": "output", "Package": package, "Test": test, "Output": f"=== RUN   {test}\n"}]
    events += [{"Action": "output", "Package": package, "Test": test, "Output": line} for line in lines]
    events.append({"Action": action, "Package": package, "Test": test})
    return events


def package_end(package, action="pass"):
    line = f"ok  \t{package}\t0.1s\n" if action == "pass" else f"FAIL\t{package}\t0.1s\n"
    return [{"Action": "output", "Package": package, "Output": "PASS\n" if action == "pass" else "FAIL\n"},
            {"Action": "output", "Package": package, "Output": line},
            {"Action": action, "Package": package}]


class GoTestDatabases(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        fake = self.root / "bin" / "go"
        fake.parent.mkdir()
        fake.write_text(FAKE_GO)
        fake.chmod(0o755)
        self.log = self.root / "go.log"
        self.summary = self.root / "summary.md"
        self.env = dict(os.environ, PATH=f"{fake.parent}{os.pathsep}{os.environ['PATH']}",
                        FAKE_GO_SCENARIO=str(self.root / "scenario.json"), FAKE_GO_LOG=str(self.log),
                        GITHUB_STEP_SUMMARY=str(self.summary),
                        RUNLOOM_CI_POSTGRES_URL="postgres://ci", RUNLOOM_CI_MONGODB_URL="mongodb://ci")
        # A developer's own URLs must not leak into either pass.
        self.env[PG], self.env[MG] = "postgres://leaked", "mongodb://leaked"

    def run_tool(self, postgres, mongodb, *args, **env):
        (self.root / "scenario.json").write_text(json.dumps({"postgres": postgres, "mongodb": mongodb}))
        return subprocess.run([sys.executable, str(SCRIPT), *args], env=self.env | env,
                              capture_output=True, text=True)

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()]

    def test_each_pass_sees_only_its_own_database(self):
        pkg = "example/store"
        result = self.run_tool({"events": test_events(pkg, "TestStore/postgres", "pass") + package_end(pkg)},
                               {"events": test_events(pkg, "TestStore/postgres", "skip", "    store_test.go:9: opt-in PostgreSQL\n") + package_end(pkg)},
                               "./internal/...")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.calls(), [
            {"args": ["test", "-json", "./internal/..."], "env": {PG: "postgres://ci"}},
            {"args": ["test", "-json", "./internal/..."], "env": {MG: "mongodb://ci"}},
        ])

    def test_driver_subtests_may_skip_in_the_other_pass(self):
        pkg = "example/store"
        postgres = test_events(pkg, "TestStore/postgres", "pass") + test_events(pkg, "TestStore/mongodb", "skip", "    x.go:3: opt-in MongoDB\n")
        mongodb = test_events(pkg, "TestStore/postgres", "skip", "    x.go:2: opt-in PostgreSQL\n") + test_events(pkg, "TestStore/mongodb", "pass")
        result = self.run_tool({"events": postgres + package_end(pkg)}, {"events": mongodb + package_end(pkg)})
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("PostgreSQL: 1 passed, 0 failed, 1 skipped", result.stdout)
        self.assertIn("MongoDB: 1 passed, 0 failed, 1 skipped", result.stdout)
        self.assertIn(f"ok  \t{pkg}\t0.1s", result.stdout)
        self.assertNotIn("PASS\n", result.stdout)
        self.assertIn("Database tests that did not run: 0", self.summary.read_text())

    def test_database_test_that_skips_in_both_passes_fails(self):
        pkg = "example/tests"
        skipped = test_events(pkg, "TestAuthoring", "skip", "    authoring_test.go:60: disposable database URL required\n") + package_end(pkg)
        result = self.run_tool({"events": skipped}, {"events": skipped})
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{pkg} TestAuthoring: skipped and never passed: disposable database URL required", result.stdout)
        self.assertIn("Database tests that did not run: 1", self.summary.read_text())

    def test_subtest_that_skips_in_its_only_pass_fails(self):
        pkg = "example/store"
        postgres = test_events(pkg, "TestStore/check", "skip", "    s.go:4: opt-in MongoDB\n") + package_end(pkg)
        mongodb = test_events(pkg, "TestStore/other", "pass") + package_end(pkg)
        result = self.run_tool({"events": postgres}, {"events": mongodb})
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{pkg} TestStore/check: skipped and never passed", result.stdout)

    def test_test_that_skips_one_database_without_naming_the_other_fails(self):
        # Passes on PostgreSQL, but skips on MongoDB with a reason that looks like a
        # PostgreSQL-only test's, for example after a typo in the MongoDB variable.
        pkg = "example/tests"
        result = self.run_tool(
            {"events": test_events(pkg, "TestAuthoring", "pass") + package_end(pkg)},
            {"events": test_events(pkg, "TestAuthoring", "skip", "    a.go:9: disposable database URL required\n") + package_end(pkg)})
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{pkg} TestAuthoring: skipped with MongoDB without naming the other database", result.stdout)

    def test_logged_lines_cannot_excuse_a_database_skip(self):
        pkg = "example/tests"
        skipped = (test_events(pkg, "TestLogged", "skip", "    a.go:3: preparing browser fixture data\n", "    a.go:4: disposable database URL not configured\n")
                   + test_events(pkg, "TestCleanup", "skip", "    c.go:9: disposable database URL required\n", "    c.go:7: closed the temporal test client\n")
                   + test_events(pkg, "TestDocker", "skip", "    b.go:5: set the URL to a docker postgres\n")
                   + package_end(pkg))
        result = self.run_tool({"events": skipped}, {"events": skipped})
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{pkg} TestLogged: skipped and never passed: preparing browser fixture data | disposable database URL not configured", result.stdout)
        self.assertIn(f"{pkg} TestCleanup: skipped and never passed: disposable database URL required | closed the temporal test client", result.stdout)
        self.assertIn(f"{pkg} TestDocker: skipped and never passed: set the URL to a docker postgres", result.stdout)

    def test_tests_that_need_another_service_may_skip_in_both_passes(self):
        pkg = "example/engine"
        skipped = (test_events(pkg, "TestEngine", "skip", "    e.go:5: requires disposable Temporal server\n")
                   + test_events(pkg, "TestLogin", "skip", "    l.go:5: set RUNLOOM_TEST_KEYCLOAK=1 for isolated Docker identity checks\n")
                   + package_end(pkg))
        result = self.run_tool({"events": skipped}, {"events": skipped})
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_failing_test_prints_its_output_and_fails(self):
        pkg = "example/store"
        failed = test_events(pkg, "TestSave", "fail", "    save_test.go:7: boom\n", "--- FAIL: TestSave (0.00s)\n") + package_end(pkg, "fail")
        result = self.run_tool({"events": failed, "exit": 1}, {"events": test_events(pkg, "TestSave", "pass") + package_end(pkg)})
        self.assertEqual(result.returncode, 1)
        self.assertIn("save_test.go:7: boom", result.stdout)
        self.assertIn(f"FAIL {pkg} TestSave", result.stdout)
        self.assertIn("(go test exit 1)", result.stdout)
        self.assertEqual(len(self.calls()), 2, "the MongoDB pass still runs after a PostgreSQL failure")

    def test_pass_killed_by_a_signal_fails(self):
        pkg = "example/store"
        result = self.run_tool({"events": [], "killed": True}, {"events": test_events(pkg, "TestSave", "pass") + package_end(pkg)})
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("(go test exit -9)", result.stdout)

    def test_panic_prints_the_running_test_output(self):
        pkg = "example/store"
        panicked = [{"Action": "run", "Package": pkg, "Test": "TestSave"},
                    {"Action": "output", "Package": pkg, "Test": "TestSave", "Output": "=== RUN   TestSave\n"},
                    {"Action": "output", "Package": pkg, "Test": "TestSave", "Output": "panic: goroutine-kaboom\n"},
                    {"Action": "output", "Package": pkg, "Output": f"FAIL\t{pkg}\t0.1s\n"},
                    {"Action": "fail", "Package": pkg}]
        result = self.run_tool({"events": panicked, "exit": 1}, {"events": test_events(pkg, "TestSave", "pass") + package_end(pkg)})
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("panic: goroutine-kaboom", result.stdout)
        self.assertIn(f"FAIL {pkg} (package failed; open tests: TestSave)", result.stdout)

    def test_output_after_a_parallel_test_ended_is_printed_on_package_failure(self):
        pkg = "example/store"
        events = (test_events(pkg, "TestQuick", "pass")
                  + [{"Action": "output", "Package": pkg, "Test": "TestQuick", "Output": "panic: test timed out after 3s\n"},
                     {"Action": "run", "Package": pkg, "Test": "TestPaused"},
                     {"Action": "output", "Package": pkg, "Test": "TestPaused", "Output": "=== PAUSE TestPaused\n"},
                     {"Action": "fail", "Package": pkg}])
        result = self.run_tool({"events": events, "exit": 1}, {"events": test_events(pkg, "TestQuick", "pass") + package_end(pkg)})
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("panic: test timed out after 3s", result.stdout)
        self.assertIn("PostgreSQL: 1 passed, 0 failed, 0 skipped", result.stdout)

    def test_counts_every_run_of_a_repeated_test(self):
        pkg = "example/store"
        events = test_events(pkg, "TestFlaky", "fail", "    f.go:3: first run\n") + test_events(pkg, "TestFlaky", "pass") + package_end(pkg, "fail")
        result = self.run_tool({"events": events, "exit": 1}, {"events": test_events(pkg, "TestFlaky", "pass") + package_end(pkg)})
        self.assertIn("PostgreSQL: 1 passed, 1 failed, 0 skipped", result.stdout)

    def test_missing_server_url_fails_before_running_tests(self):
        env = dict(self.env)
        del env["RUNLOOM_CI_MONGODB_URL"]
        self.env = env
        result = self.run_tool({"events": []}, {"events": []})
        self.assertEqual(result.returncode, 2)
        self.assertIn("RUNLOOM_CI_MONGODB_URL", result.stderr)
        self.assertFalse(self.log.exists())


if __name__ == "__main__":
    unittest.main()
