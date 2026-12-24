#!/usr/bin/env python3
"""Delete every runZero asset that matches a search query.

Run it on a schedule (for example daily, with cron or Windows Task Scheduler).
Each run:

  1. Exports every asset that matches SEARCH_QUERY (paged asset export).
  2. Logs the matches (asset id, first address, first hostname).
  3. Deletes them with the bulk delete API, DELETE_BATCH_SIZE at a time.

Nothing is deleted if the export fails part way through, or if more assets
match than MAX_DELETES. The script exits with status 0 on success and 1 on
any failure, so a scheduler can alert on it.

Needs Python 3.8 or later and nothing outside the standard library.
Deletion is permanent: test the query on the Assets page first.
"""

# ---------------------------------------------------------------------------
# Settings: edit these before running.
# ---------------------------------------------------------------------------

# runZero console address.
#   US SaaS:     https://console.runzero.com
#   EU SaaS:     https://console-eu.runzero.com
#   Self-hosted: your own console address
CONSOLE_URL = "https://console.runzero.com"

# Organization API token for the organization to clean up (starts with "OT").
# An export-only token cannot delete assets. Keep this file readable only by
# the account that runs it.
ORG_API_TOKEN = ""

# Every asset that matches this query is deleted. Test it on the Assets page
# first. An empty query is refused, because it would match every asset.
SEARCH_QUERY = ""

# If more assets match than this, nothing is deleted and the run fails.
# Set to 0 for no limit.
MAX_DELETES = 1000

# TLS certificate checks. Leave VERIFY_TLS on. For a self-hosted console with
# a private CA, set CA_BUNDLE to the path of that CA's PEM file instead.
VERIFY_TLS = True
CA_BUNDLE = ""

# Optional path to append the run log to, as well as printing it.
# Example: "/var/log/runzero-asset-auto-delete.log". Leave empty to only print.
LOG_FILE = ""

# ---------------------------------------------------------------------------
# Advanced settings: the defaults are fine for most estates.
# ---------------------------------------------------------------------------

EXPORT_PAGE_SIZE = 1000          # assets per export page
DELETE_BATCH_SIZE = 500          # asset ids per bulk delete request
MAX_PAGES = 1000                 # export page limit (1,000,000 assets at 1,000 a page)
LOG_ASSET_LIMIT = 200            # matches listed one by one in the log
EXPORT_TIMEOUT = 600             # seconds per export request
DELETE_TIMEOUT = 300             # seconds per delete request
MAX_RETRIES = 3                  # retries after the first attempt
RETRY_BACKOFF = 2.0              # first retry wait in seconds, doubling each time
RETRY_MAX_BACKOFF = 60.0         # longest wait between retries, in seconds

# ---------------------------------------------------------------------------
# No changes needed below this line.
# ---------------------------------------------------------------------------

import datetime
import email.utils
import http.client
import json
import logging
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

EXPORT_PATH = "/api/v1.0/export/org/assets.json"
DELETE_PATH = "/api/v1.0/org/assets/bulk/delete"
USER_AGENT = "runzero-asset-query-auto-delete/1.0"

# The export is a read, so any transient failure is safe to retry.
EXPORT_RETRY_STATUSES = (408, 425, 429, 500, 502, 503, 504)
# A delete is retried only when the server says it did not process the
# request. A 500 or a dropped connection may mean the delete already happened.
DELETE_RETRY_STATUSES = (429, 503)

log = logging.getLogger("asset-query-auto-delete")


class RunError(Exception):
    """A failure that ends the run. The message is safe to log."""


def setup_logging():
    log.setLevel(logging.INFO)
    log.handlers[:] = []
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(fmt)
    log.addHandler(stream)
    if LOG_FILE:
        handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
        handler.setFormatter(fmt)
        log.addHandler(handler)


def ssl_context():
    if not VERIFY_TLS:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    if CA_BUNDLE:
        return ssl.create_default_context(cafile=CA_BUNDLE)
    return ssl.create_default_context()


def base_url():
    raw = (CONSOLE_URL or "").strip()
    parsed = urllib.parse.urlsplit(raw)
    if parsed.scheme not in ("https", "http") or not parsed.netloc:
        raise RunError("CONSOLE_URL must be a full address such as https://console.runzero.com")
    # Keep scheme and host only; the API paths are added by the script.
    return "{}://{}".format(parsed.scheme, parsed.netloc)


def retry_wait(attempt, retry_after):
    """Seconds to wait before the next attempt, honouring Retry-After."""
    wait = min(RETRY_BACKOFF * (2 ** attempt), RETRY_MAX_BACKOFF)
    if retry_after:
        value = retry_after.strip()
        if value.isdigit():
            wait = float(value)
        else:
            try:
                when = email.utils.parsedate_to_datetime(value)
                now = datetime.datetime.now(datetime.timezone.utc)
                wait = max(0.0, (when - now).total_seconds())
            except (TypeError, ValueError, IndexError, OverflowError):
                pass
    return min(wait, RETRY_MAX_BACKOFF)


def short(body):
    text = body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)
    text = " ".join(text.split())
    return text[:300]


def request(method, url, token, ctx, timeout, retry_statuses, retry_transport, body=None):
    """Send one API request with bounded retries.

    Returns (status, body_bytes). Raises RunError with a short, token-free
    message when the request cannot be completed.
    """
    headers = {
        "Authorization": "Bearer " + token,
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"

    attempt = 0
    while True:
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            status = exc.code
            try:
                payload = exc.read() if exc.fp else b""
            except (OSError, http.client.HTTPException):
                payload = b""
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            if status in retry_statuses and attempt < MAX_RETRIES:
                wait = retry_wait(attempt, retry_after)
                log.warning("status %s from %s, retrying in %.0fs (%d of %d)",
                            status, method, wait, attempt + 1, MAX_RETRIES)
                time.sleep(wait)
                attempt += 1
                continue
            raise RunError("status {}: {}".format(status, short(payload)))
        except (urllib.error.URLError, OSError, http.client.HTTPException) as exc:
            # Covers DNS failures, refused connections, TLS errors and timeouts.
            reason = getattr(exc, "reason", exc)
            if isinstance(reason, ssl.SSLCertVerificationError):
                raise RunError("TLS certificate check failed: {}. For a private CA set CA_BUNDLE".format(reason))
            if retry_transport and attempt < MAX_RETRIES:
                wait = retry_wait(attempt, None)
                log.warning("connection error (%s), retrying in %.0fs (%d of %d)",
                            reason, wait, attempt + 1, MAX_RETRIES)
                time.sleep(wait)
                attempt += 1
                continue
            raise RunError("connection error: {}".format(reason))


def describe(asset):
    parts = []
    for key in ("addresses", "names"):
        values = asset.get(key)
        if isinstance(values, list) and values and values[0] not in (None, ""):
            parts.append(str(values[0]))
    return " ".join(parts) or "(no address or name)"


def export_matches(url, token, ctx, query):
    """Return every matching asset, walking all export pages.

    Any failure raises before anything is deleted, so a partial match list
    is never acted on.
    """
    matches = []
    seen = set()
    skipped = 0
    start_key = ""
    used_keys = set()

    for page in range(1, MAX_PAGES + 1):
        params = {
            "search": query,
            "fields": "id,addresses,names",
            "page_size": str(EXPORT_PAGE_SIZE),
        }
        if start_key:
            params["start_key"] = start_key
        page_url = url + EXPORT_PATH + "?" + urllib.parse.urlencode(params)

        try:
            status, body = request("GET", page_url, token, ctx, EXPORT_TIMEOUT,
                                   EXPORT_RETRY_STATUSES, retry_transport=True)
        except RunError as exc:
            msg = str(exc)
            if msg.startswith("status 401") or msg.startswith("status 403"):
                log.error("use an Organization API token for the organization you want to clean up")
            elif msg.startswith("status 400"):
                log.error("runZero rejected the search query; check it on the Assets page")
            raise RunError("could not export matching assets (page {}): {}".format(page, msg))

        if status == 204 or not body.strip():
            data = None
        else:
            try:
                data = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                raise RunError("export page {} was not JSON (status {}): {}".format(page, status, short(body)))

        # With page_size set the export answers {"assets": [...], "next_key": "..."}.
        # A bare array is the unpaged shape and is the whole result.
        if data is None:
            rows, next_key = [], ""
        elif isinstance(data, list):
            rows, next_key = data, ""
        elif isinstance(data, dict):
            rows = data.get("assets") or []
            next_key = data.get("next_key") or ""
            if not isinstance(rows, list) or not isinstance(next_key, str):
                raise RunError("export page {} had an unexpected shape".format(page))
        else:
            raise RunError("export page {} had an unexpected shape".format(page))

        for asset in rows:
            if not isinstance(asset, dict):
                skipped += 1
                continue
            asset_id = asset.get("id")
            asset_id = asset_id.strip() if isinstance(asset_id, str) else ""
            if not asset_id:
                skipped += 1
                continue
            if asset_id in seen:
                continue
            seen.add(asset_id)
            matches.append({"id": asset_id, "label": describe(asset)})

        next_key = next_key.strip()
        if not next_key:
            if skipped:
                log.warning("skipped %d export row(s) with no asset id", skipped)
            return matches
        if next_key in used_keys:
            raise RunError("the export returned the same next_key twice ({}); stopping".format(next_key))
        used_keys.add(next_key)
        start_key = next_key

    raise RunError("the export did not finish within MAX_PAGES ({}) pages; nothing was deleted".format(MAX_PAGES))


def delete_assets(url, token, ctx, ids):
    """Delete ids in batches. Returns (deleted, failures)."""
    deleted = 0
    failures = []
    total_batches = (len(ids) + DELETE_BATCH_SIZE - 1) // DELETE_BATCH_SIZE
    for index in range(total_batches):
        batch = ids[index * DELETE_BATCH_SIZE:(index + 1) * DELETE_BATCH_SIZE]
        number = index + 1
        try:
            request("POST", url + DELETE_PATH, token, ctx, DELETE_TIMEOUT,
                    DELETE_RETRY_STATUSES, retry_transport=False,
                    body={"asset_ids": batch})
        except RunError as exc:
            failures.append("batch {}: {}".format(number, exc))
            log.error("delete batch %d of %d failed: %s", number, total_batches, exc)
            continue
        deleted += len(batch)
        log.info("deleted batch %d of %d (%d of %d assets)", number, total_batches, deleted, len(ids))
    return deleted, failures


def check_settings():
    token = (ORG_API_TOKEN or "").strip()
    if not token:
        raise RunError("ORG_API_TOKEN is not set")
    query = (SEARCH_QUERY or "").strip()
    if not query:
        raise RunError("SEARCH_QUERY is empty; refusing to run because it would match every asset")
    for name, value, minimum in (("MAX_DELETES", MAX_DELETES, 0),
                                 ("EXPORT_PAGE_SIZE", EXPORT_PAGE_SIZE, 1),
                                 ("DELETE_BATCH_SIZE", DELETE_BATCH_SIZE, 1),
                                 ("MAX_PAGES", MAX_PAGES, 1),
                                 ("MAX_RETRIES", MAX_RETRIES, 0)):
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            raise RunError("{} must be a whole number of at least {}".format(name, minimum))
    if CA_BUNDLE and not VERIFY_TLS:
        raise RunError("CA_BUNDLE is set but VERIFY_TLS is off; turn VERIFY_TLS on to use it")
    return base_url(), token, query


def run():
    url, token, query = check_settings()
    ctx = ssl_context()

    log.info("console %s", url)
    log.info("query %s", query)
    if not VERIFY_TLS:
        log.warning("TLS certificate checks are off")

    matches = export_matches(url, token, ctx, query)
    if not matches:
        log.info("no assets match the query, nothing to delete")
        return

    log.info("%d asset(s) match the query", len(matches))
    for asset in matches[:LOG_ASSET_LIMIT]:
        log.info("  %s  %s", asset["id"], asset["label"])
    if len(matches) > LOG_ASSET_LIMIT:
        log.info("  ... and %d more", len(matches) - LOG_ASSET_LIMIT)

    if MAX_DELETES > 0 and len(matches) > MAX_DELETES:
        raise RunError(
            "{} assets match, which is more than MAX_DELETES ({}); nothing was deleted. "
            "Check the query, then raise MAX_DELETES if this is expected".format(len(matches), MAX_DELETES))

    ids = [asset["id"] for asset in matches]
    deleted, failures = delete_assets(url, token, ctx, ids)
    log.info("deleted %d of %d asset(s)", deleted, len(ids))
    if failures:
        raise RunError("{} delete batch(es) failed after deleting {} asset(s); first error: {}".format(
            len(failures), deleted, failures[0]))


def main():
    try:
        setup_logging()
    except OSError as exc:
        print("FAILED: could not open LOG_FILE: {}".format(exc), file=sys.stderr)
        return 1
    try:
        run()
    except RunError as exc:
        log.error("FAILED: %s", exc)
        return 1
    except KeyboardInterrupt:
        log.error("FAILED: interrupted")
        return 1
    except Exception:
        log.exception("FAILED: unexpected error")
        return 1
    log.info("finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
