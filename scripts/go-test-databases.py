#!/usr/bin/env python3
"""Run a Go module's tests once per database and fail when a database test does not run.

Database tests skip when RUNLOOM_TEST_POSTGRES_URL or RUNLOOM_TEST_MONGODB_URL is
unset. Each pass sets only one of them, so a test that tries PostgreSQL first also
runs on MongoDB. After both passes, the run fails when a test:

- skipped and passed in no pass, so it never reached a database; or
- skipped in one pass without naming the other database in its name or skip
  reason, so it did not run on the database of that pass.

A skip is allowed when every line the test logged names another service
(OTHER_SERVICES), for example Temporal.

Run it from a Go module directory with both server URLs set:

  RUNLOOM_CI_POSTGRES_URL=postgres://... RUNLOOM_CI_MONGODB_URL=mongodb://... \\
    python3 scripts/go-test-databases.py [go test arguments]
"""
import json
import os
import re
import subprocess
import sys

# name, URL variable the tests read, variable with the CI server URL, the other database
PASSES = (
    ("PostgreSQL", "RUNLOOM_TEST_POSTGRES_URL", "RUNLOOM_CI_POSTGRES_URL", "mongo"),
    ("MongoDB", "RUNLOOM_TEST_MONGODB_URL", "RUNLOOM_CI_MONGODB_URL", "postgres"),
)
# Skips that wait for something CI does not start: Temporal, Keycloak, a browser,
# a tool, an external database connector or a local deployment.
OTHER_SERVICES = re.compile(
    r"temporal|keycloak|browser (fixture|verification)|(helm|docker) not installed|RUNLOOM_CONNECTOR_TEST_"
    r"|local (sample MongoDB|authenticated deployment|security integration|isolated service database)",
    re.IGNORECASE,
)
LOCATION = re.compile(r"^\s*\S+\.go:\d+: ?")


def skip_lines(lines):
    """Return what a skipped test logged: its t.Skip message and any other t.Log lines."""
    return [LOCATION.sub("", line).strip() for line in lines
            if not line.lstrip().startswith(("=== ", "--- ")) and line.strip()] or ["(no reason given)"]


def run_pass(name, variable, url, args):
    env = {k: v for k, v in os.environ.items() if k not in {p[1] for p in PASSES}}
    env[variable] = url
    print(f"::group::go test with {name} only ({variable})", flush=True)
    process = subprocess.Popen(["go", "test", "-json", *args], env=env,
                               stdout=subprocess.PIPE, text=True)
    output, late, finished = {}, {}, set()
    counts, passed, skipped, failures = {"pass": 0, "fail": 0, "skip": 0}, set(), {}, []
    for line in process.stdout:
        try:
            event = json.loads(line)
        except ValueError:
            print(line, end="")
            continue
        action, test = event.get("Action"), event.get("Test")
        package = event.get("Package") or event.get("ImportPath")
        key = (package, test)
        if action == "build-output":
            print(event.get("Output", ""), end="")
        elif action == "output":
            if not test:
                if event["Output"] != "PASS\n":  # go test prints only "ok" for a passing package
                    print(event["Output"], end="")
            elif key in finished:
                # With parallel tests, a later panic or timeout can be tagged with a test that already ended.
                late.setdefault(package, []).append(event["Output"])
            else:
                output.setdefault(key, []).append(event["Output"])
        elif test and action in counts:
            counts[action] += 1
            finished.add(key)
            if action == "pass":
                passed.add(key)
            elif action == "skip":
                skipped[key] = skip_lines(output.get(key, []))
            else:
                failures.append(key)
                print("".join(output.get(key, [])), end="")
        elif not test and action == "fail":
            # A panic, timeout or os.Exit ends the package without a fail event for the
            # tests still open, so print what they and any late output wrote.
            unfinished = [k for k in output if k[0] == package and k not in finished]
            for k in unfinished:
                print("".join(output[k]), end="")
            print("".join(late.get(package, [])), end="")
            failures.append((package, "(package failed; open tests: " + (", ".join(k[1] for k in unfinished) or "none") + ")"))
    status = process.wait()
    print("::endgroup::", flush=True)
    summary = f"{name}: {counts['pass']} passed, {counts['fail']} failed, {counts['skip']} skipped"
    print(summary + (f" (go test exit {status})" if status else ""), flush=True)
    for package, test in failures:
        print(f"  FAIL {package} {test}")
    return status, passed, skipped, summary


def missing_database_tests(passes):
    """Return (package, test, reason) for database tests that did not run where they should."""
    passed = set().union(*(result[1] for result in passes))
    problems = {}
    for (name, _, _, other), (_, _, skipped, _) in zip(PASSES, passes):
        for key, lines in skipped.items():
            # Allowed only when everything the test logged waits for another service, so
            # a Log or Cleanup line cannot excuse a database skip.
            if all(OTHER_SERVICES.search(line) for line in lines):
                continue
            reason = " | ".join(lines)
            if key not in passed:
                problems[key] = f"skipped and never passed: {reason}"
            elif other not in (key[1] + " " + reason).lower() and key not in problems:
                problems[key] = f"skipped with {name} without naming the other database: {reason}"
    return sorted((package, test, why) for (package, test), why in problems.items())


def main(args):
    missing = [ci for _, _, ci, _ in PASSES if not os.environ.get(ci)]
    if missing:
        print("Set " + " and ".join(missing) + " to disposable servers.", file=sys.stderr)
        return 2
    passes = [run_pass(name, variable, os.environ[ci], args or ["./..."])
              for name, variable, ci, _ in PASSES]
    status = 1 if any(result[0] != 0 for result in passes) else 0
    problems = missing_database_tests(passes)
    if problems:
        print("These database tests did not run on the database of a pass. A test that"
              " needs one database must name the other one in its name or skip reason:")
        for package, test, why in problems:
            print(f"  {package} {test}: {why}")
        status = 1
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_file:
        with open(summary_file, "a") as out:
            out.write("".join(f"- {result[3]}\n" for result in passes))
            out.write(f"- Database tests that did not run: {len(problems)}\n")
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
