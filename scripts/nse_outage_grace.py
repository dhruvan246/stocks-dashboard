#!/usr/bin/env python3
"""Decide whether a failed NSE filings fetch should turn the refresh-fundamentals run red.

Called by the LAST step of .github/workflows/refresh-fundamentals.yml when the fetch step failed.
Exit 0 = warning only (short NSE-side outage), exit 1 = red run (fail LOUD, the old behaviour).

Warning only when BOTH hold:
  1. update_fundamentals.py wrote the outage marker: every transport failed AND the Cloudflare
     Worker (which Akamai lets through) got a 5xx, meaning NSE itself served an error/HTML page.
     A block of our runners alone never writes the marker.
  2. The current streak of failed fetches began less than NSE_OUTAGE_GRACE_H hours ago (default 12),
     timed from the first failed run after the last run whose fetch succeeded (season-guard skips
     are ignored, so a weekend with no runs does not count as outage time).
Anything else, including any error while asking the GitHub API, fails LOUD.

Why (2026-12-12): NSE's results API answered with an HTML page for ~7 h; six hourly runs went red
although every other step ran and the next good run re-fetched the whole 120-day window.
"""
import datetime
import json
import os
import subprocess
import sys

MARKER = os.environ.get("NSE_OUTAGE_MARKER", "/tmp/nse_outage.txt")
GRACE_H = float(os.environ.get("NSE_OUTAGE_GRACE_H", "12"))
REPO = os.environ.get("GITHUB_REPOSITORY", "dhruvan246/stocks-dashboard")
THIS_RUN = os.environ.get("GITHUB_RUN_ID", "")
JOB = "refresh-fundamentals"
SURFACE = "Surface XBRL fetch failure"


def gh(path):
    out = subprocess.run(["gh", "api", path], check=True, capture_output=True, text=True, timeout=60).stdout
    return json.loads(out)


def outage_start():
    """When the CURRENT streak of failed fetches began: the start time of the oldest run with a failed
    fetch ("Surface XBRL fetch failure" ran) since the newest run whose fetch succeeded (that step
    skipped). Runs the season guard skipped don't count either way, so an off-season or weekend gap
    between runs is not mistaken for outage time. Returns (found_good, start): start None with
    found_good True = this run is the first failure of the streak; found_good False = no successful
    fetch in the last 100 runs."""
    runs = gh("repos/%s/actions/workflows/refresh-fundamentals.yml/runs?status=completed&per_page=100" % REPO)
    start = None
    for r in runs.get("workflow_runs", []):
        if str(r.get("id")) == THIS_RUN or r.get("conclusion") not in ("success", "failure"):
            continue
        for j in gh("repos/%s/actions/runs/%s/jobs" % (REPO, r["id"])).get("jobs", []):
            if j.get("name") != JOB or j.get("conclusion") not in ("success", "failure"):
                continue
            surface = {s.get("name"): s.get("conclusion") for s in j.get("steps", [])}.get(SURFACE)
            if surface == "skipped":
                return True, start
            if surface in ("success", "failure") and j.get("started_at"):
                start = datetime.datetime.fromisoformat(j["started_at"].replace("Z", "+00:00"))
    return False, start


def main():
    if not os.path.exists(MARKER):
        print("::error::NSE XBRL fetch failed this run and it is NOT an NSE-side outage "
              "(no outage marker) — season/payload bakes still ran")
        return 1
    why = open(MARKER).read().strip()
    try:
        now = datetime.datetime.now(datetime.timezone.utc)
        found_good, start = outage_start()
    except Exception as e:   # can't measure the outage -> don't hide the failure
        print("::error::NSE outage (%s) and the run-history lookup failed (%s) — failing LOUD" % (why, e))
        return 1
    if not found_good:
        print("::error::NSE outage (%s) and no successful fetch in the last 100 runs — failing LOUD" % why)
        return 1
    start = start or now    # no earlier failure in this streak: this run is the first
    age_h = (now - start).total_seconds() / 3600
    if age_h < GRACE_H:
        print("::warning::NSE served no filings data this run (%s). Outage so far %.1f h (grace %g h) — "
              "the next good run re-fetches the whole 120-day window, so nothing is lost." % (why, age_h, GRACE_H))
        return 0
    print("::error::NSE outage (%s) has lasted %.1f h (grace %g h) — failing LOUD" % (why, age_h, GRACE_H))
    return 1


if __name__ == "__main__":
    sys.exit(main())
