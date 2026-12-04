# This is a runZero Custom Integration, please see https://github.com/runZeroInc/runzero-custom-integrations for details.
# This script was generated with AI.

CONFIG = {
    "id": "runzero-rerun-failed-scans",
    "name": "Rerun Failed Scans",
    # "internal", not "inbound": this script reports no assets. It reads the
    # task list of the runZero organization it is pointed at and creates new
    # scan tasks through that organization's own API, the same model as
    # runzero-scan-passive-assets and runzero-task-sync.
    "type": "internal",
    "description": "Reruns scan tasks that failed in the lookback window with the same configuration, unless the same scan has already succeeded or is running again.",
    "version": "1",
    "maturity": "beta",
    "minVersion": "5.1.260818.0",
    "params": [
        {
            "key": "url",
            "label": "runZero console URL",
            "type": "url",
            "required": False,
            "default": "https://console.runzero.com",
        },
        {
            "key": "org_api_token",
            "label": "runZero organization API token",
            "type": "secret",
            "required": True,
            "description": "An organization (OT) token with task read and write access. Export (ET) tokens cannot create scans.",
        },
        {
            "key": "org_id",
            "label": "Organization ID",
            "type": "string",
            "required": False,
            "description": "Only needed when the token is an account token. Organization tokens are already bound to their organization.",
        },
        {
            "key": "lookback_hours",
            "label": "Lookback window (hours)",
            "type": "int",
            "required": False,
            "default": 25,
            "min": 1,
            "max": 168,
            "description": "A scan task counts as a candidate when it reached a failed status within this many hours. For a daily schedule, 25 keeps a one hour overlap so a run that starts late never leaves a gap; overlap is harmless because a scan that was already rerun is skipped.",
        },
        {
            "key": "task_search_filter",
            "label": "Additional task search filter",
            "type": "string",
            "required": False,
            "default": "",
            "description": "Optional task search terms appended to the failed-task query, using the Tasks page syntax, for example name:\"Nightly\" or site:\"HQ\". Leave empty to consider every scan in the organization.",
        },
        {
            "key": "include_explorer_unavailable",
            "label": "Treat 'explorer unavailable' cancellations as failures",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Scheduled runs whose Explorer never picked them up are recorded by the platform as canceled with an 'explorer unavailable' error rather than as errors. On by default so they are rerun once the Explorer is back; cancellations made by a person are never rerun.",
        },
        {
            "key": "fallback_any_explorer",
            "label": "Use any connected Explorer when the original one is offline",
            "type": "bool",
            "required": False,
            "default": False,
            "description": "Off by default: a scan from a different Explorer may not reach the same networks. When off, a rerun whose Explorer is still offline is reported as an error and tried again on the next run while it stays in the window.",
        },
        {
            "key": "max_reruns_per_scan",
            "label": "Maximum automatic reruns per scan within the window",
            "type": "int",
            "required": False,
            "default": 3,
            "min": 1,
            "max": 50,
            "description": "Stops a scan that keeps failing from being rerun indefinitely. Counted per scan lineage over the lookback window.",
        },
        {
            "key": "dry_run",
            "label": "Dry run",
            "type": "bool",
            "required": False,
            "default": False,
            "description": "Log what would be rerun without creating anything. Useful for the first run.",
        },
    ],
    "includes": {
        "tls_": OPTIONS_TLS,
        "http_": OPTIONS_HTTP,
    },
}
load('http', http_put='put', http_patch='patch', http_post='post', 'get_json', 'bearer', 'url_encode')
load('json', json_decode='decode')
load('kwargs', 'get_http_options', 'get_bool', 'get_int', 'get_string')
load('coerce', 'as_text', 'as_dict', 'dicts', 'as_int')
load('time', 'now', 'sleep')
load('re', re_search='search')

LOG = "rerun-failed-scans"

# runZero task statuses, from platform models/task.go, categorised the way the
# console's own statusToCategory map (actions/tasks.go) renders them.
# `processed` is what the cruncher sets once a scan's results have been
# ingested; `completed` is the other status the console shows as completed.
# Everything in FAILED_STATUSES is terminal without a successful result, and
# anything in neither list is still queued, running, or being processed.
SUCCEEDED_STATUSES = ["processed", "completed"]
FAILED_STATUSES = ["error", "canceled", "cancelled", "stopped", "removed"]

# /api/v1.0/org/tasks redacts sensitive task parameters to this literal
# (actions/authz/scrub/scrub.go): the selected scan credentials, SNMP
# communities and v3 settings, and every probe option flagged Sensitive.
# A redacted value must never be sent back as a real one.
REDACTED = "[redacted]"
NIL_UUID = "00000000-0000-0000-0000-000000000000"

# Task parameters that describe one particular run rather than the scan's
# configuration. The hub adds the first group when it hands a task to an
# Explorer (actions/hub.go), and once a scan is processed the cruncher writes
# the Explorer's copy of the parameters back onto the task
# (actions/cruncher_task.go), so a failed task can carry all of them.
# max-data-acquisition-end-ts in particular is the absolute deadline computed
# from max-data-acquisition-hours at dispatch; copied forward it would abort
# the rerun the moment it starts.
RUNTIME_PARAM_KEYS = {
    "task_id": True,
    "site_id": True,
    "server-time": True,
    "agent-settings": True,
    "max-data-acquisition-end-ts": True,
    "sample-targets": True,
    "sample-excludes": True,
    "sample-duration": True,
    "credentialsEncrypted": True,
    "task-stopped": True,
    "task-last-started-at": True,
    "explorer-mode": True,
    "diagnostic-cpu-profile": True,
    "diagnostic-trace": True,
    # Scan options that live on the task model, not in params. They are set
    # explicitly below from the failed task's own fields.
    "scan-name": True,
    "scan-description": True,
    "scan-frequency": True,
    "scan-start": True,
    "scan-grace-period": True,
    "scan-template": True,
    "scan_template": True,
    "template-id": True,
    "agent": True,
    "explorer": True,
    "explorer-group-id": True,
    "hosted-zone-id": True,
    "hosted-zone-name": True,
}

# The rerun is created a few minutes in the future and then pulled forward.
# The scan API (PUT /org/sites/{id}/scan) accepts the scanner settings but
# not every stored parameter: the selected credentials, SNMP communities and
# the maximum scan time are only settable through PATCH /org/tasks/{id}, and
# PATCH only edits tasks that are recurring or not yet due. A `new` task is not
# handed to an Explorer until its start time has passed (actions/hub.go), so
# the hold is what makes the second step possible. The API stores the start
# time at minute resolution, so keep this well above one minute.
RERUN_HOLD_SECONDS = 300

# The PATCH handler reads the task back from the database replica, so a PATCH
# sent straight after the PUT can 404 for a moment. Retried with a short wait.
PATCH_ATTEMPTS = 4

# Written into the description of every rerun. It is how a rerun is tied back
# to the scan it repeats (the lineage: the recurring parent, or the original
# one-off task), how reruns of reruns are counted, and how a later run of this
# script finds reruns through the task search (description:lineage=<id>).
MARKER_RE = r"\[rerun-failed-scans attempt=(\d+) of=([0-9a-fA-F-]{36}) lineage=([0-9a-fA-F-]{36})\]"

def uuid_or_empty(value):
    """A UUID string, or "" for None, null, blank and the nil UUID the API uses for unset references."""
    text = as_text(value).lower()
    if text == "" or text == "null" or text == NIL_UUID:
        return ""
    return text

def api_url(ctx, path, params=None):
    query = {}
    if params:
        query.update(params)
    if ctx["org_id"]:
        query["_oid"] = ctx["org_id"]
    url = ctx["base_url"] + path
    if query:
        url += "?" + url_encode(query)
    return url

def api_error_text(resp):
    """The API's own words for a failed call, without echoing a whole body."""
    if not resp:
        return "no response"
    detail = ""
    if resp.body and resp.body[0:1] == "{":
        data = json_decode(resp.body)
        if type(data) == "dict":
            parts = []
            for key in ["error", "detail", "details"]:
                value = as_text(data.get(key))
                if value and value not in parts:
                    parts.append(value)
            detail = "; ".join(parts)
    if not detail:
        detail = as_text(resp.body)[0:200]
    return "status {}: {}".format(resp.status_code, detail)

def parse_json_object(body):
    if not body or body[0:1] != "{":
        return None
    data = json_decode(body)
    if type(data) != "dict":
        return None
    return data

def list_tasks(ctx, search):
    """GET /api/v1.0/org/tasks filtered by a task search. Returns (tasks, err)."""
    data, err = get_json(api_url(ctx, "/api/v1.0/org/tasks", {"search": search}), **ctx["http"])
    if err:
        return [], err
    return dicts(data), None

def parse_marker(task):
    m = re_search(MARKER_RE, as_text(task.get("description")))
    if m == None:
        return None
    return {
        "attempt": as_int(m.groups[1]),
        "of": as_text(m.groups[2]).lower(),
        "lineage": as_text(m.groups[3]).lower(),
    }

def lineage_of(task):
    """The identity of the scan a task is a run of.

    A rerun created by this script carries its lineage in the marker. A run of a
    recurring scan is identified by its parent (hub.go copies the parent's
    configuration into every child). A one-off scan is its own lineage.
    """
    marker = parse_marker(task)
    if marker:
        return marker["lineage"]
    parent = uuid_or_empty(task.get("parent_id"))
    if parent:
        return parent
    return uuid_or_empty(task.get("id"))

def runner_of(task):
    """Where a task runs: a hosted zone, an Explorer group, or one Explorer."""
    for key in ["hosted_zone_id", "explorer_group_id", "agent_id"]:
        value = uuid_or_empty(task.get(key))
        if value:
            return key + ":" + value
    return ""

def task_label(task):
    return "{} ({})".format(uuid_or_empty(task.get("id")), as_text(task.get("name")) or "unnamed")

def explorer_unavailable(task):
    # The platform records a scheduled run its Explorer never picked up as
    # canceled with this error (actions/hub.go), for both recurring children
    # and one-off scans that passed their grace period.
    error = as_text(task.get("error")).lower()
    return "explorer unavailable" in error or "agent unavailable" in error

def candidate_skip_reason(task):
    """Why a task returned by the failure search is not a network scan this script should rerun."""
    if as_text(task.get("type")) != "scan":
        return "not a scan task"
    params = as_dict(task.get("params"))
    # Connector and custom integration tasks that run on an Explorer are stored
    # as type scan with source_id of the integration (actions/ingest.go); the
    # runZero scanner is source 1. Their script source and keyword arguments
    # are sensitive parameters that cannot be read back, so they cannot be
    # repeated faithfully from here.
    if "source_id" in task and as_int(task.get("source_id"), default=1) != 1:
        return "integration task, not a network scan"
    if as_text(params.get("explorer-mode")).lower() == "true":
        return "integration task, not a network scan"
    if "custom-integration" in as_text(params.get("probes")):
        return "custom integration task"
    # Stopping a task from the console or API writes "task canceled by <user>"
    # and task-stopped=true (actions/tasks.go), whatever status the Explorer
    # then reports; that is a decision, not a failure.
    if as_text(params.get("task-stopped")).lower() == "true":
        return "stopped by a user"
    if as_text(task.get("error")).lower().startswith("task canceled by"):
        return "canceled by a user"
    status = as_text(task.get("status")).lower()
    if status != "error" and not explorer_unavailable(task):
        return "canceled, not failed"
    return ""

def find_failed_tasks(ctx):
    """Scan tasks that reached a failed status inside the window. Fails the run when the list cannot be read."""
    base = "type:scan recur:false updated_at:<{}h".format(ctx["lookback_hours"])
    if ctx["task_search_filter"]:
        base += " " + ctx["task_search_filter"]

    # The failure list IS the work list, so a failed read is a failed run and
    # not an organization that happened to have a quiet day.
    found = {}
    errored, err = list_tasks(ctx, base + " status:error")
    if err:
        fail("{}: could not read the task list: {}".format(LOG, err))
    for task in errored:
        found[uuid_or_empty(task.get("id"))] = task

    if ctx["include_explorer_unavailable"]:
        canceled, err = list_tasks(ctx, base + " status:cancel")
        if err:
            fail("{}: could not read the canceled task list: {}".format(LOG, err))
        for task in canceled:
            found[uuid_or_empty(task.get("id"))] = task

    candidates = []
    skipped = {}
    for task_id, task in found.items():
        if not task_id:
            continue
        reason = candidate_skip_reason(task)
        if reason:
            skipped[reason] = skipped.get(reason, 0) + 1
            continue
        candidates.append(task)
    for reason, count in skipped.items():
        print("{}: ignoring {} task(s): {}".format(LOG, count, reason))
    return candidates

def later_activity(ctx, task, lineage):
    """Runs of the same scan created after the failed task. Returns (tasks, err).

    Three searches, each narrowed server-side to created_at after the failure:
    the recurring parent's other children, reruns carrying this lineage, and
    tasks with the same name in the same site on the same runner, which is
    what a person re-running the scan from the console produces.
    """
    task_id = uuid_or_empty(task.get("id"))
    created = as_int(task.get("created_at"))
    after = " created_at:>{}".format(created)
    queries = []
    # The lineage is the recurring parent for a child AND for a rerun of a
    # child (a rerun has no parent_id of its own), so a scheduled run that
    # succeeded after yesterday's rerun failed is still seen. A one-off is its
    # own lineage and has no parent to ask about.
    if lineage and lineage != task_id:
        queries.append("type:scan recur:false parent_id:{}{}".format(lineage, after))
    queries.append("type:scan recur:false description:lineage={}{}".format(lineage, after))
    name = as_text(task.get("name"))
    site = uuid_or_empty(task.get("site_id"))
    runner = runner_of(task)
    # The search syntax quotes a value with double quotes; a name that
    # contains one cannot be searched exactly, and the other two searches
    # still apply.
    if name and site and '"' not in name:
        queries.append('type:scan recur:false site_id:{} name:="{}"{}'.format(site, name, after))

    seen = {}
    rows = []
    for query in queries:
        found, err = list_tasks(ctx, query)
        if err:
            return [], err
        same_name_query = query.find(" name:=") >= 0
        for row in found:
            row_id = uuid_or_empty(row.get("id"))
            if not row_id or row_id == task_id or row_id in seen:
                continue
            if as_int(row.get("created_at")) <= created:
                continue
            if as_text(row.get("type")) != "scan" or as_text(row.get("recur")).lower() == "true":
                continue
            # Same name and site is only the same scan when it also runs from
            # the same place; two schedules that share a name but cover
            # different networks from different Explorers must not hide each
            # other's failures.
            if same_name_query and runner_of(row) != runner:
                continue
            seen[row_id] = True
            rows.append(row)
    return rows, None

def blocking_later_task(rows):
    """The later run that makes a rerun unnecessary, as (reason, task), or (None, None)."""
    ordered = sorted(rows, key=lambda row: as_int(row.get("created_at")), reverse=True)
    for row in ordered:
        status = as_text(row.get("status")).lower()
        if status in SUCCEEDED_STATUSES:
            return "completed successfully", row
        if status not in FAILED_STATUSES:
            # Queued, running, or processing: not a success yet, but a second
            # copy of the same scan is never the right answer, and the next
            # run of this script will see the outcome.
            return "is already queued or running (status {})".format(status), row
    return None, None

def fetch_raw_params(ctx, task_id):
    """The task's parameters as stored, from the export API. Returns (params, err).

    GET /api/v1.0/org/tasks redacts the selected credentials, SNMP communities
    and other sensitive values; the task export (actions/import_export.go)
    returns the stored parameters, so it is the source for those. If this ever
    changes, the caller degrades to scanner defaults for those keys and says so.
    """
    url = api_url(ctx, "/api/v1.0/export/org/tasks.json", {"search": "id:" + task_id, "fields": "id,params"})
    data, err = get_json(url, **ctx["http"])
    if err:
        return None, err
    for row in dicts(data):
        if uuid_or_empty(row.get("id")) == task_id:
            return as_dict(row.get("params")), None
    return None, "task not present in the export"

def effective_params(scrubbed, raw):
    """The failed task's configuration as the scan API should receive it.

    Returns (params, dropped): run-specific keys removed, every value a string
    (the scan API binds the body as string to string), redacted values replaced
    from the export where available and dropped otherwise, with the dropped
    key names reported so the operator knows what fell back to defaults.
    """
    params = {}
    dropped = []
    for key, value in scrubbed.items():
        key = as_text(key)
        if not key or key in RUNTIME_PARAM_KEYS:
            continue
        text = as_text(value)
        if text == REDACTED:
            if raw == None or key not in raw:
                dropped.append(key)
                continue
            text = as_text(raw.get(key))
            if text == REDACTED:
                dropped.append(key)
                continue
            # An empty stored value is still the configuration: an SNMP
            # community list the operator cleared must not come back as the
            # scanner's public,private default.
        params[key] = text
    return params, sorted(dropped)

def summarize_keys(keys, limit=12):
    keys = sorted(keys)
    if len(keys) <= limit:
        return ", ".join(keys)
    return "{} and {} more".format(", ".join(keys[:limit]), len(keys) - limit)

def with_marker(description, attempt, task_id, lineage):
    marker = "[rerun-failed-scans attempt={} of={} lineage={}]".format(attempt, task_id, lineage)
    # A rerun of a rerun replaces the previous marker rather than stacking them.
    base = re_search(MARKER_RE, description)
    if base != None:
        description = (description[:base.start] + description[base.end:]).strip()
    if description:
        return description + "\n\n" + marker
    return marker

def build_scan_options(task, params, attempt, lineage, use_runner, use_template):
    """Map a failed task onto the ScanOptions body of PUT /org/sites/{site_id}/scan.

    Scanner settings travel in params under the same keys the API stores them
    with (api_org_sites_scan.go writes task.Params from the request keys).
    The rest come from the task model: name, description, template, grace
    period, and where it ran. The schedule is always a single immediate run.
    """
    body = {}
    for key, value in params.items():
        body[key] = value
    body["scan-name"] = as_text(task.get("name"))
    body["scan-description"] = with_marker(as_text(task.get("description")), attempt, uuid_or_empty(task.get("id")), lineage)
    body["scan-frequency"] = "once"
    body["scan-start"] = str(now().unix + RERUN_HOLD_SECONDS)
    grace = as_int(task.get("grace_period"))
    if grace > 0:
        body["scan-grace-period"] = str(grace)
    template = uuid_or_empty(task.get("template_id"))
    if use_template and template:
        body["scan-template"] = template
    # Exactly one of these may be set (validateExplorerAssignment).
    hosted_zone = uuid_or_empty(task.get("hosted_zone_id"))
    explorer_group = uuid_or_empty(task.get("explorer_group_id"))
    agent = uuid_or_empty(task.get("agent_id"))
    if hosted_zone:
        body["hosted-zone-id"] = hosted_zone
    elif use_runner and explorer_group:
        body["explorer-group-id"] = explorer_group
    elif use_runner and agent:
        body["agent"] = agent
    return body

def put_scan(ctx, site_id, body):
    """Create the scan. Returns (task, err). Not retried: a repeated PUT is a second scan."""
    url = api_url(ctx, "/api/v1.0/org/sites/{}/scan".format(site_id))
    resp = http_put(url, json=body, **ctx["http"])
    if not resp or resp.status_code != 200:
        return None, api_error_text(resp)
    task = parse_json_object(resp.body)
    if task == None or not uuid_or_empty(task.get("id")):
        return None, "the scan API answered without a task id"
    return task, None

def patch_task(ctx, task_id, params, start_time):
    """Apply the remaining parameters and release the hold. Returns err or None."""
    url = api_url(ctx, "/api/v1.0/org/tasks/{}".format(task_id))
    body = {"start_time": start_time}
    if params:
        body["params"] = params
    last = ""
    for attempt in range(PATCH_ATTEMPTS):
        resp = http_patch(url, json=body, **ctx["http"])
        if resp and resp.status_code == 200:
            return None
        last = api_error_text(resp)
        # 404 straight after the create is replica lag; 5xx and no response are
        # transient. Anything else is a real rejection and will not change.
        if resp and resp.status_code not in [404, 429, 500, 502, 503, 504]:
            return last
        if attempt + 1 < PATCH_ATTEMPTS:
            sleep("{}s".format(2 * (attempt + 1)))
    return last

def stop_task(ctx, task_id):
    resp = http_post(api_url(ctx, "/api/v1.0/org/tasks/{}/stop".format(task_id)), **ctx["http"])
    return resp and resp.status_code == 200

def runner_rejected(err):
    text = err.lower()
    return "agent" in text or "explorer" in text

def rerun_task(ctx, task, attempt, lineage):
    """Create a new one-off scan with the failed task's configuration. Returns (new_task_id, err)."""
    task_id = uuid_or_empty(task.get("id"))
    site_id = uuid_or_empty(task.get("site_id"))
    if not site_id:
        return "", "the task has no site"

    raw, raw_err = fetch_raw_params(ctx, task_id)
    if raw_err:
        print("{}: could not read the stored parameters of {} from the task export ({}); sensitive values fall back to scanner defaults".format(LOG, task_id, raw_err))
    params, dropped = effective_params(as_dict(task.get("params")), raw)
    if dropped:
        print("{}: {} parameter(s) of {} are redacted by the API and could not be recovered; the rerun uses scanner defaults for them (this covers the selected scan credentials and SNMP settings when present): {}".format(
            LOG, len(dropped), task_id, summarize_keys(dropped)))

    if ctx["dry_run"]:
        print("{}: dry run, would create a scan in site {} named {} with {} parameter(s) and runner {}".format(
            LOG, site_id, as_text(task.get("name")) or "unnamed", len(params), runner_of(task) or "any explorer"))
        return "", None

    use_runner = True
    use_template = True
    created = None
    err = ""
    # The scan API validates the Explorer before the template, so the two
    # adjustments can be needed in either order; each is made at most once.
    for _ in range(3):
        body = build_scan_options(task, params, attempt, lineage, use_runner, use_template)
        created, err = put_scan(ctx, site_id, body)
        if not err:
            break
        if use_template and "scan-template" in body and "template" in err.lower():
            # A template that has since been deleted or unshared should not
            # stop the scan itself; its settings are already in the parameters.
            print("{}: the scan template of {} is no longer usable ({}); creating the rerun without the template link".format(LOG, task_id, err))
            use_template = False
            continue
        if use_runner and ctx["fallback_any_explorer"] and runner_rejected(err) and "hosted-zone-id" not in body:
            print("{}: the Explorer of {} is not available ({}); retrying with any connected Explorer in the site".format(LOG, task_id, err))
            use_runner = False
            continue
        break
    if err:
        return "", "could not create the scan: {}".format(err)

    new_id = uuid_or_empty(created.get("id"))

    # Whatever the scan API did not store exactly as the failed task had it
    # is applied through PATCH while the task is still held. A stored value
    # that comes back redacted is a probe option the scan API did take
    # (scrub.go redacts SNMP settings and sensitive probe options, all of
    # which apiSetProbesAndOptions stores verbatim), so it is trusted rather
    # than sent a second time through an endpoint whose request logging only
    # masks top-level keys. The credential selection is never stored by the
    # scan API, so it always ends up here.
    stored = as_dict(created.get("params"))
    remaining = {}
    for key, value in params.items():
        stored_value = as_text(stored.get(key))
        if stored_value == REDACTED or stored_value == value:
            continue
        remaining[key] = value
    # Sixty seconds in the past rather than exactly now: the hub only takes a
    # task whose start time has passed on the console's clock, and this
    # Explorer's clock need not agree with it to the second.
    err = patch_task(ctx, new_id, remaining, now().unix - 60)
    if err:
        # Left alone, the held task would start on its own after the hold with
        # an incomplete configuration, which is the one outcome this script
        # exists to avoid.
        if stop_task(ctx, new_id):
            return "", "created task {} but could not apply its parameters ({}); the task was removed".format(new_id, err)
        return "", "created task {} but could not apply its parameters ({}) or remove it; cancel it in the console".format(new_id, err)

    if remaining:
        # Sensitive probe options the failed task never used come back as
        # empty strings and are re-applied as such; naming them would bury the
        # keys that matter.
        named = [key for key in remaining.keys() if remaining[key] != ""]
        summary = summarize_keys(named)
        if len(named) < len(remaining):
            summary = "{}, plus {} empty value(s)".format(summary, len(remaining) - len(named)) if named else "{} empty value(s)".format(len(remaining))
        print("{}: applied {} parameter(s) to {} that the scan API does not take directly: {}".format(
            LOG, len(remaining), new_id, summary))
    return new_id, None

def main(**kwargs):
    token = kwargs["org_api_token"]
    ctx = {
        "base_url": get_string(kwargs, "url", default="https://console.runzero.com").rstrip("/"),
        "org_id": get_string(kwargs, "org_id", default="").strip(),
        "http": get_http_options(kwargs, "http_", "tls_", {"Authorization": bearer(token)}),
        "lookback_hours": get_int(kwargs, "lookback_hours", default=25),
        "task_search_filter": get_string(kwargs, "task_search_filter", default="").strip(),
        # get_bool rather than kwargs.get: a bool can arrive as the string
        # "false", and `if "false":` is true in Starlark.
        "include_explorer_unavailable": get_bool(kwargs, "include_explorer_unavailable", default=True),
        "fallback_any_explorer": get_bool(kwargs, "fallback_any_explorer", default=False),
        "max_reruns": get_int(kwargs, "max_reruns_per_scan", default=3),
        "dry_run": get_bool(kwargs, "dry_run", default=False),
    }
    if ctx["dry_run"]:
        print("{}: dry run, nothing will be created".format(LOG))

    failed = find_failed_tasks(ctx)
    if not failed:
        print("{}: no failed scan tasks in the last {} hour(s)".format(LOG, ctx["lookback_hours"]))
        return None

    # One rerun per scan, for its newest failure. A scan that failed several
    # times in the window (an hourly schedule, or yesterday's rerun failing
    # too) is still one scan that needs one new run.
    lineages = {}
    for task in failed:
        lineage = lineage_of(task)
        if lineage not in lineages:
            lineages[lineage] = []
        lineages[lineage].append(task)
    print("{}: {} failed scan task(s) in the last {} hour(s) across {} scan(s)".format(
        LOG, len(failed), ctx["lookback_hours"], len(lineages)))

    created = 0
    planned = 0
    errors = []
    for lineage in sorted(lineages.keys()):
        runs = sorted(lineages[lineage], key=lambda t: as_int(t.get("created_at")), reverse=True)
        newest = runs[0]
        if len(runs) > 1:
            print("{}: {} older failure(s) of the same scan are superseded by {}".format(LOG, len(runs) - 1, task_label(newest)))

        previous_reruns = 0
        for run in runs:
            if parse_marker(run) != None:
                previous_reruns += 1
        if previous_reruns >= ctx["max_reruns"]:
            print("{}: not rerunning {}: it has already been rerun {} time(s) in the window without success (max_reruns_per_scan={})".format(
                LOG, task_label(newest), previous_reruns, ctx["max_reruns"]))
            continue

        later, err = later_activity(ctx, newest, lineage)
        if err:
            # Without knowing whether the scan already ran again, creating one
            # risks a duplicate; the failure stays visible for the next run.
            errors.append("{}: could not check for later runs: {}".format(task_label(newest), err))
            continue
        reason, blocker = blocking_later_task(later)
        if reason:
            print("{}: not rerunning {}: the same scan {} since, as task {}".format(LOG, task_label(newest), reason, task_label(blocker)))
            continue

        planned += 1
        print("{}: rerunning {} (status {}, error: {})".format(
            LOG, task_label(newest), as_text(newest.get("status")), as_text(newest.get("error")) or "none"))
        new_id, err = rerun_task(ctx, newest, previous_reruns + 1, lineage)
        if err:
            errors.append("{}: {}".format(task_label(newest), err))
            continue
        if new_id:
            created += 1
            print("{}: created task {} to rerun {}".format(LOG, new_id, task_label(newest)))

    if ctx["dry_run"]:
        print("{}: dry run complete, {} scan(s) would have been rerun".format(LOG, planned))
    else:
        print("{}: created {} rerun(s) for {} failed scan(s)".format(LOG, created, len(lineages)))
    if errors:
        fail("{}: {} scan(s) could not be rerun: {}".format(LOG, len(errors), " | ".join(errors[:5])))
    return None
