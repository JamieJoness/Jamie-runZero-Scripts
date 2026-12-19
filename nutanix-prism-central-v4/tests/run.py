#!/usr/bin/env python3
"""Run the Nutanix Prism Central v4 fixture scenarios.

  python3 nutanix-prism-central-v4/tests/run.py          # every scenario
  python3 nutanix-prism-central-v4/tests/run.py happy    # one scenario

Each scenario under tests/fixtures/ stands up the declarative HTTP fixture
server from the runzero-custom-integrations checkout and runs the real runZero
scanner binary against it. The harness (server, runner, invariants) is imported
from that checkout unchanged, so nothing is copied here. Point RUNZERO_SCANNER
at a rumble-scanner binary and, when that repository is not a sibling of this
one, RUNZERO_CUSTOM_INTEGRATIONS at its root.
"""

import glob
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(HERE))
HARNESS_REPO = os.environ.get(
    "RUNZERO_CUSTOM_INTEGRATIONS",
    os.path.join(os.path.dirname(REPO_ROOT), "runzero-custom-integrations"),
)

sys.path.insert(0, os.path.join(HARNESS_REPO, "tests"))

try:
    from harness import runner  # noqa: E402
except ImportError as exc:
    raise SystemExit(
        "could not import the fixture harness from %s/tests: %s\n"
        "set RUNZERO_CUSTOM_INTEGRATIONS to a runzero-custom-integrations checkout" % (HARNESS_REPO, exc)
    )


def main(argv):
    selector = argv[0] if argv else ""
    paths = sorted(glob.glob(os.path.join(HERE, "fixtures", "*.json")))
    if selector:
        paths = [p for p in paths if os.path.basename(p)[: -len(".json")] == selector]
    if not paths:
        print("no scenarios matched %r" % selector)
        return 1

    scanner = runner.scanner_path()
    failed = 0
    for path in paths:
        ok, name, failures = runner.run_scenario(path, scanner, REPO_ROOT)
        print("%s  %s" % ("PASS" if ok else "FAIL", name), flush=True)
        for failure in failures:
            print("        %s" % failure, flush=True)
        failed += 0 if ok else 1
    print("%d scenario(s), %d failed" % (len(paths), failed))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
