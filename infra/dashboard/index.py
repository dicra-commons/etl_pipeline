"""DiCRA ETL ops dashboard, served from a Lambda Function URL.

Read-only view over CloudWatch Logs (pipeline runs + live tail), EventBridge
Scheduler (next run), CloudFormation (stack events) and CodeBuild (image builds).
Runs are identified by log stream, so history outlives the ~1h ECS task retention.
"""
import calendar
import base64
import hashlib
import hmac
import shlex
import threading
import time as _time
from concurrent.futures import ThreadPoolExecutor
import json
import pathlib
import os
import re
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import boto3
from botocore.config import Config as BotoConfig

PAGE = (pathlib.Path(__file__).with_name("page.html")).read_text()
LOGIN = (pathlib.Path(__file__).with_name("login.html")).read_text()

LOG_GROUP = os.environ["LOG_GROUP"]
BUILD_LOG_GROUP = os.environ.get("BUILD_LOG_GROUP", "")
STACK_NAME = os.environ["STACK_NAME"]
BUILD_PROJECT = os.environ.get("BUILD_PROJECT", "")
TOKEN = os.environ["DASHBOARD_TOKEN"]
PIPELINES = [p for p in os.environ.get("PIPELINES", "").split(",") if p]
# A launch that fails - Fargate vCPU quota, for instance - surfaces nowhere in
# EventBridge, so the UI compares a batch against what it should have been.
SHARD_COUNTS = {kv.split(":")[0]: int(kv.split(":")[1])
                for kv in os.environ.get("SHARD_COUNTS", "").split(",") if ":" in kv}
REGION = os.environ.get("AWS_REGION", "ap-south-1")
SESSION_HOURS = 12
COOKIE = "dicra_session"
CLUSTER_ARN = os.environ["CLUSTER_ARN"]
DATA_BUCKET = os.environ.get("DATA_BUCKET", "dicratiler")
DATA_PREFIX = os.environ.get("DATA_PREFIX", "dicra-dev/parameters-v3").strip("/")

_CACHE = {}
_CACHE_LOCK = threading.Lock()
STATE_TTL = 4.0          # seconds; the page polls every 5
COVERAGE_TTL = 600.0     # the raster/ scan is ~30s over ~116k objects
CONFIG_BUCKET = os.environ.get("CONFIG_BUCKET", "")
COVERAGE_KEY = "cache/coverage.json"


def _cached(key, ttl, build):
    """Serve a recent result rather than refetching on every poll.

    Lambda keeps the container warm between invocations, so this genuinely
    absorbs repeat polls from several open dashboards.
    """
    now = _time.time()
    with _CACHE_LOCK:
        hit = _CACHE.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = build()
    with _CACHE_LOCK:
        _CACHE[key] = (now, value)
    return value


def _sign(expiry_ms):
    mac = hmac.new(TOKEN.encode(), str(expiry_ms).encode(), hashlib.sha256).digest()
    return f"{expiry_ms}.{base64.urlsafe_b64encode(mac).decode().rstrip('=')}"


def _valid_session(cookie_header):
    """Check a signed session cookie.

    The signature is over the expiry and keyed by the shared secret, so a cookie
    cannot be forged or its lifetime extended without the secret. Constant-time
    compare, and the expiry is enforced server side.
    """
    if not cookie_header:
        return False
    for part in cookie_header.split(";"):
        name, _, value = part.strip().partition("=")
        if name != COOKIE or "." not in value:
            continue
        expiry, _, _sig = value.partition(".")
        if not expiry.isdigit() or int(expiry) < int(_time.time() * 1000):
            return False
        return hmac.compare_digest(value, _sign(int(expiry)))
    return False


# Tailing ~90 streams at once is enough concurrency to trip CloudWatch's rate
# limit, and a throttled call that is silently swallowed shows up as a run
# randomly reporting INCOMPLETE. Adaptive retries absorb it.
logs = boto3.client("logs", config=BotoConfig(
    retries={"max_attempts": 8, "mode": "adaptive"}))
ecs = boto3.client("ecs")
s3 = boto3.client("s3")
sched = boto3.client("scheduler")
cfn = boto3.client("cloudformation")
codebuild = boto3.client("codebuild")

# shard= is absent on unsharded pipelines and on runs from before sharding existed.
# entrypoint.sh emits two shapes. The normal one carries shard and duration;
# the early bail-out for an unknown pipeline carries neither, so requiring
# duration_s made a real FAILED run look INCOMPLETE - worse than useless, since
# it hides the exit code that says what went wrong.
RESULT_RE = re.compile(
    r"DICRA_RESULT status=(?P<status>\w+) pipeline=(?P<pipeline>\S+?)"
    r"(?: shard=(?P<shard>\d+)/(?P<shards>\d+))?"
    r" exit=(?P<exit>-?\d+)(?: duration_s=(?P<dur>\d+))?")
# Monthly: cron(min hour <dom|L> * ? *)   Daily: cron(min hour * * ? *)
# Weekly:  cron(min hour ? * <DOW> *)
# The Schedule page can produce all three, so all three must be understood here.
CRON_RE = re.compile(r"cron\((\d+) (\d+) (\d+|L|\*) (\d+|\*) \? \*\)")
CRON_DOW_RE = re.compile(r"cron\((\d+) (\d+) \? \* ([A-Za-z]{3}) \*\)")
DOW_NUM = {"MON": 0, "TUE": 1, "WED": 2, "THU": 3, "FRI": 4, "SAT": 5, "SUN": 6}
# How far back the run history goes. Bounded per pipeline rather than globally,
# so eight sentinel2 shards cannot crowd out a single-shard pipeline's history.
STREAM_PAGES = 6            # 6 x 50 = 300 streams scanned at most
STREAMS_PER_PIPELINE = 16
# A stream with no result marker but a recent event is still running.
RUNNING_GRACE_MS = 5 * 60 * 1000


def _next_fire(expression, tz_name="Asia/Kolkata"):
    """Next fire time for the monthly, daily and weekly crons this stack uses.

    Returns None for anything else rather than pretending to be a cron library.
    """
    expression = expression or ""
    m = CRON_RE.fullmatch(expression)
    dow = CRON_DOW_RE.fullmatch(expression) if not m else None
    if not m and not dow:
        return None
    if dow:
        minute, hour, day_name = dow.groups()
        minute, hour = int(minute), int(hour)
        try:
            tz = ZoneInfo(tz_name or "Asia/Kolkata")
        except Exception:
            tz = ZoneInfo("Asia/Kolkata")
        now_local = datetime.now(tz).replace(tzinfo=None)
        want = DOW_NUM.get(day_name.upper())
        if want is None:
            return None
        for ahead in range(8):
            cand = (now_local + timedelta(days=ahead)).replace(
                hour=hour, minute=minute, second=0, microsecond=0)
            if cand.weekday() == want and cand > now_local:
                return int(cand.replace(tzinfo=tz).timestamp() * 1000)
        return None

    minute, hour, dom_raw, mon_raw = m.groups()
    minute, hour = int(minute), int(hour)
    want_month = None if mon_raw == "*" else int(mon_raw)
    # Use the schedule's declared timezone rather than a hardcoded offset, so
    # changing it in the template cannot silently skew the next-fire time.
    try:
        tz = ZoneInfo(tz_name or "Asia/Kolkata")
    except Exception:
        tz = ZoneInfo("Asia/Kolkata")
    now_local = datetime.now(tz).replace(tzinfo=None)
    if dom_raw == "*":
        # Daily: today if the time is still ahead, otherwise tomorrow.
        cand = now_local.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if cand <= now_local:
            cand += timedelta(days=1)
        return int(cand.replace(tzinfo=tz).timestamp() * 1000)
    year, month = now_local.year, now_local.month
    # A yearly schedule pins the month too, so walk forward to it rather than
    # trying every month. 25 steps covers two years from any starting point.
    for _ in range(25):
        if want_month is not None and month != want_month:
            month += 1
            if month > 12:
                month, year = 1, year + 1
            continue
        # "L" is the last day of that month, which varies and includes leap years.
        dom = calendar.monthrange(year, month)[1] if dom_raw == "L" else int(dom_raw)
        try:
            candidate = now_local.replace(
                year=year, month=month, day=dom, hour=hour, minute=minute,
                second=0, microsecond=0)
        except ValueError:      # e.g. day 30 in February
            candidate = None
        if candidate and candidate > now_local:
            return int(candidate.replace(tzinfo=tz).timestamp() * 1000)
        month += 1
        if month > 12:
            month, year = 1, year + 1
    return None


def _filter_all(pattern, start_ms, streams=None, max_events=6000):
    """Paginated filter_log_events, scoped to the streams we actually show.

    Scanning the whole log group does not work here. The API returns events
    oldest-first and will hand back mostly-empty pages with a nextToken while it
    is still scanning, so a page budget spent on old data never reaches recent
    events - every current run then looks INCOMPLETE because its result marker
    was simply never read. Measured: 20 pages over a 95-day window returned 59
    events and stopped ten days short of today.

    Passing logStreamNames bounds the scan to the ~100 streams on screen rather
    than the group's whole history, so the window no longer drives the cost.
    The API takes at most 100 names, hence the chunking.
    """
    out = []
    chunks = ([list(streams)[i:i + 100] for i in range(0, len(streams), 100)]
              if streams else [None])
    for chunk in chunks:
        token, pages = None, 0
        while pages < 30:
            kwargs = {"logGroupName": LOG_GROUP, "filterPattern": pattern,
                      "startTime": start_ms, "limit": 1000}
            if chunk:
                kwargs["logStreamNames"] = chunk
            if token:
                kwargs["nextToken"] = token
            try:
                resp = logs.filter_log_events(**kwargs)
            except logs.exceptions.ResourceNotFoundException:
                return out
            out.extend(resp.get("events", []))
            token = resp.get("nextToken")
            pages += 1
            if not token or len(out) >= max_events:
                break
    return out


# A finished run's result marker is immutable, so it only ever needs reading
# once. This survives warm Lambda invocations, which turns the steady state from
# ~90 get_log_events calls per poll into roughly none - the browser polls every
# two seconds, and re-tailing everything each time was tripping CloudWatch's rate
# limit and making random runs report INCOMPLETE.
# Every pipeline logs a line of its own when it reaches the end. Seeing it is
# what separates "finished, but lost a few items" from "stopped partway" - a
# distinction the exit code alone cannot make, because one lost band out of 324
# exits non-zero exactly like dying on the first state does.
DONE_RE = re.compile(
    r"PIPELINE EXECUTION COMPLETED|PIPELINE COMPLETED|Pipeline complete in"
    r"|pipeline completed successfully", re.I)

_MARKER_MEMO = {}
_MARKER_MEMO_MAX = 4000


def _stream_facts(stream_names, start_ms):
    """Per-stream result marker and error count, read once and remembered.

    Both are immutable once a run has finished, so a stream is only ever read
    while it is still running. The group-wide scans this replaces cost 14
    seconds a call: filter_log_events returns events oldest-first in mostly-empty
    pages, so a page budget is spent on history and never reaches today - which
    is what made finished runs report INCOMPLETE. Scoped to one stream the same
    query answers in half a second and needs no paging at all.
    """
    def read(name):
        marker, errors = None, 0
        for attempt in range(3):
            try:
                evs = logs.get_log_events(logGroupName=LOG_GROUP, logStreamName=name,
                                          startFromHead=False, limit=40).get("events", [])
                break
            except Exception:
                if attempt == 2:
                    return name, None          # a throttle must not read as "never finished"
                _time.sleep(0.4 * (attempt + 1))
        reached_end = False
        for ev in reversed(evs):
            msg = ev.get("message", "")
            if DONE_RE.search(msg):
                reached_end = True
            if marker is None and "DICRA_RESULT" in msg:
                marker = msg
        if marker is None:
            return name, None                  # still running; check again next poll
        try:
            r = logs.filter_log_events(
                logGroupName=LOG_GROUP, logStreamNames=[name],
                filterPattern='?"| ERROR" ?"Traceback" ?"BOOTSTRAP_FATAL"',
                startTime=start_ms, limit=1000)
            errors = len(r.get("events", []))
        except Exception:
            errors = 0
        return name, {"message": marker, "errors": errors, "done": reached_end}

    todo = [n for n in stream_names if n not in _MARKER_MEMO]
    if todo:
        with ThreadPoolExecutor(max_workers=8) as pool:
            for name, fact in pool.map(read, todo):
                if fact:
                    _MARKER_MEMO[name] = fact
        if len(_MARKER_MEMO) > _MARKER_MEMO_MAX:
            for k in list(_MARKER_MEMO)[:len(_MARKER_MEMO) - _MARKER_MEMO_MAX]:
                _MARKER_MEMO.pop(k, None)
    return {n: _MARKER_MEMO[n] for n in stream_names if n in _MARKER_MEMO}


def _live_task_ids():
    """Running tasks from ECS, with enough detail to show one before it logs.

    Errors are returned rather than swallowed: losing this silently downgrades
    healthy long-running jobs to INCOMPLETE with no clue why.
    """
    try:
        arns = ecs.list_tasks(cluster=CLUSTER_ARN,
                              desiredStatus="RUNNING").get("taskArns", [])
        ids = {a.split("/")[-1] for a in arns}
        detail = {}
        for chunk in [arns[i:i + 100] for i in range(0, len(arns), 100)]:
            for t in ecs.describe_tasks(cluster=CLUSTER_ARN, tasks=chunk).get("tasks", []):
                env = {e["name"]: e["value"]
                       for c in (t.get("overrides", {}).get("containerOverrides") or [])
                       for e in (c.get("environment") or [])}
                family = (t.get("taskDefinitionArn", "").split("/")[-1].split(":")[0]
                          .replace("dicra-etl-", ""))
                started = t.get("startedAt") or t.get("createdAt")
                detail[t["taskArn"].split("/")[-1]] = {
                    "pipeline": family,
                    "shard": (f'{env["SHARD_INDEX"]}/?' if "SHARD_INDEX" in env else None),
                    "started_ms": int(started.timestamp() * 1000) if started else None,
                }
        return ids, detail, None
    except Exception as exc:
        return set(), {}, f"{type(exc).__name__}: {exc}"


# Environment that shapes what a run actually does, as opposed to the plumbing
# that just tells it where things live. Only these are worth a column.
RUN_PARAMS = ("PERIOD", "SHARD_COUNT", "MAX_RUNTIME_SECONDS", "BAND_WORKERS",
              "CDS_WORKERS", "ZONAL_WORKERS", "ZARR_WORKERS", "UPLOAD_WORKERS",
              "PRODUCT_WORKERS", "HTTP_POOL_SIZE", "FORCE_REFRESH")


def _task_params(pipeline):
    """What the scheduler hands the container: sizing plus its environment.

    The schedules themselves only override SHARD_INDEX; everything else lives on
    the task definition, so both have to be read to show the real launch.
    """
    try:
        td = ecs.describe_task_definition(
            taskDefinition=f"dicra-etl-{pipeline}")["taskDefinition"]
    except Exception as exc:
        return {"error": str(exc)}
    env = {e["name"]: e["value"]
           for e in td["containerDefinitions"][0].get("environment", [])}
    return {
        "cpu": int(td["cpu"]) / 1024,
        "memory_gb": int(td["memory"]) / 1024,
        "revision": td["revision"],
        "run": {k: env[k] for k in RUN_PARAMS if k in env},
        "other": {k: v for k, v in sorted(env.items()) if k not in RUN_PARAMS},
    }


def _schedules():
    """Cron, next-fire and launch parameters per pipeline.

    Shards of one pipeline share a cron and a task definition; they differ only
    in the SHARD_INDEX each schedule overrides.
    """
    out = {}
    listed = sched.list_schedules(NamePrefix="dicra-etl-").get("Schedules", [])
    wanted, shards = [], {}
    for x in listed:
        name = re.sub(r"-\d+$", "", x["Name"].replace("dicra-etl-", ""))
        shards[name] = shards.get(name, 0) + 1
        if name not in {w[0] for w in wanted}:
            wanted.append((name, x["Name"]))
    with ThreadPoolExecutor(max_workers=16) as pool:
        params = dict(zip([w[0] for w in wanted],
                          pool.map(lambda w: _task_params(w[0]), wanted)))
        for (name, full), res in zip(wanted, pool.map(
                lambda w: _safe_get_schedule(w[1]), wanted)):
            if res:
                out[name] = {
                    "expression": res.get("ScheduleExpression"),
                    "timezone": res.get("ScheduleExpressionTimezone"),
                    "state": res.get("State"),
                    "next_ms": _next_fire(res.get("ScheduleExpression"),
                                  res.get("ScheduleExpressionTimezone")),
                    "tasks": shards.get(name, 1),
                    "params": params.get(name) or {},
                }
    return out


def _safe_get_schedule(name):
    try:
        return sched.get_schedule(Name=name)
    except Exception:
        return None


def _stack_events(now_ms):
    try:
        return [{"ts": int(e["Timestamp"].timestamp() * 1000),
                 "resource": e.get("LogicalResourceId"),
                 "type": e.get("ResourceType"),
                 "status": e.get("ResourceStatus"),
                 "reason": e.get("ResourceStatusReason", "")}
                for e in cfn.describe_stack_events(StackName=STACK_NAME)["StackEvents"][:25]]
    except Exception as exc:
        return [{"ts": now_ms, "resource": "-", "type": "-",
                 "status": "QUERY_FAILED", "reason": str(exc)}]


def _builds():
    if not BUILD_PROJECT:
        return []
    try:
        ids = codebuild.list_builds_for_project(
            projectName=BUILD_PROJECT, sortOrder="DESCENDING")["ids"][:5]
        if not ids:
            return []
        out = []
        for b in codebuild.batch_get_builds(ids=ids)["builds"]:
            li = b.get("logs", {})
            out.append({
                "id": b["id"].split(":")[-1][:8],
                "status": b["buildStatus"],
                "ts": int(b["startTime"].timestamp() * 1000),
                "phase": b.get("currentPhase", ""),
                "duration_s": int((b.get("endTime", b["startTime"]) - b["startTime"]).total_seconds()),
                "stream": li.get("streamName"),
                "group": li.get("groupName"),
            })
        return out
    except Exception:
        return []


def _collect_state():
    now_ms = int(time.time() * 1000)

    # 50 is the API ceiling per page, and AWS forbids combining
    # orderBy=LastEventTime with a name prefix, so the only way to see every
    # pipeline is to page through and split by name here. A single page was not
    # enough: one sharded sentinel2 run is eight streams, so its history alone
    # pushed lst off the end and the dashboard reported it as never having run.
    streams = []
    try:
        token = None
        for _ in range(STREAM_PAGES):
            kw = {"logGroupName": LOG_GROUP, "orderBy": "LastEventTime",
                  "descending": True, "limit": 50}
            if token:
                kw["nextToken"] = token
            resp = logs.describe_log_streams(**kw)
            streams.extend(resp.get("logStreams", []))
            token = resp.get("nextToken")
            if not token:
                break
    except logs.exceptions.ResourceNotFoundException:
        streams = []            # nothing has run yet

    # Keep a bounded slice per pipeline. This is what stops a noisy pipeline
    # from hiding a quiet one, and it also keeps the scan window below tight.
    per = {}
    kept = []
    for st in sorted(streams,
                     key=lambda x: x.get("lastEventTimestamp") or x.get("creationTime") or 0,
                     reverse=True):
        name = st["logStreamName"].split("/")[0]
        if per.get(name, 0) >= STREAMS_PER_PIPELINE:
            continue
        per[name] = per.get(name, 0) + 1
        kept.append(st)
    streams = kept

    # Only the streams above are shown, so scan back to the oldest of them
    # rather than a fixed 95 days - that was most of this endpoint's latency.
    oldest = min((st.get("firstEventTimestamp") or st.get("creationTime") or now_ms)
                 for st in streams) if streams else now_ms
    window = max(oldest - 60_000, now_ms - 95 * 86400 * 1000)

    # These lookups are independent and all I/O, so overlap them.
    with ThreadPoolExecutor(max_workers=6) as pool:
        names = [st["logStreamName"] for st in streams]
        f_facts = pool.submit(_stream_facts, names, window)
        f_live = pool.submit(_live_task_ids)
        f_sched = pool.submit(_schedules)
        f_events = pool.submit(_stack_events, now_ms)
        f_builds = pool.submit(_builds)

    facts = f_facts.result()
    outcomes, errors, completed = {}, {}, set()
    for name, fact in facts.items():
        m = RESULT_RE.search(fact["message"])
        if m:
            outcomes[name] = {
                "status": m.group("status"), "exit": int(m.group("exit")),
                "duration_s": int(m.group("dur")) if m.group("dur") else None,
                "shard": (f'{m.group("shard")}/{m.group("shards")}'
                          if m.group("shards") else None)}
        # The pipelines swallow per-state exceptions and still exit 0, so the exit
        # code alone would report a run that processed nothing as SUCCESS. The
        # error count is what downgrades those to DEGRADED.
        if fact["errors"]:
            errors[name] = fact["errors"]
        if fact.get("done"):
            completed.add(name)

    live, live_detail, live_error = f_live.result()

    schedules = f_sched.result()

    runs = {p: [] for p in PIPELINES}
    for st in streams:
        name = st["logStreamName"]
        pipeline = name.split("/")[0]
        if pipeline not in runs:
            continue
        last = st.get("lastEventTimestamp", st.get("creationTime", 0))
        outcome = outcomes.get(name)
        n_err = errors.get(name, 0)
        task_id = name.split("/")[-1]
        if task_id in live:
            status = "RUNNING"             # authoritative, from ECS
        elif outcome:
            status = outcome["status"]
            # A run that printed its own completion line did the work; anything
            # it lost was individual items, not the whole run. Calling that
            # FAILED sends the team hunting for a crash that never happened.
            if status in ("SUCCESS", "FAILED") and (n_err or status == "FAILED"):
                status = "PARTIAL" if name in completed else status
        elif now_ms - last < RUNNING_GRACE_MS:
            status = "RUNNING"             # ECS already forgot it, log is fresh
        else:
            status = "INCOMPLETE"          # died without printing its marker
        runs[pipeline].append({
            "stream": name,
            "task": name.split("/")[-1][:8],
            "started_ms": st.get("firstEventTimestamp", st.get("creationTime")),
            "last_ms": last,
            "status": status,
            "duration_s": (outcome or {}).get("duration_s"),
            "exit": (outcome or {}).get("exit"),
            "shard": (outcome or {}).get("shard"),
            "errors": n_err,
        })

    # ECS knows about a task the moment it starts; its log stream may not exist
    # for another minute. Without this a freshly launched run is simply absent.
    known = {r["stream"].split("/")[-1] for rs in runs.values() for r in rs}
    for task_id in live - known:
        detail = live_detail.get(task_id) or {}
        pipeline = detail.get("pipeline")
        if pipeline in runs:
            runs[pipeline].append({
                "stream": f"{pipeline}/etl/{task_id}",
                "task": task_id[:8],
                "started_ms": detail.get("started_ms") or now_ms,
                "last_ms": detail.get("started_ms") or now_ms,
                "status": "STARTING", "duration_s": None, "exit": None,
                "shard": detail.get("shard"), "errors": 0,
            })

    pipelines = []
    for p in PIPELINES:
        history = sorted(runs[p], key=lambda r: r["last_ms"] or 0, reverse=True)
        pipelines.append({
            "name": p,
            "expected_shards": SHARD_COUNTS.get(p, 1),
            "latest": history[0] if history else None,
            "runs": history[:12],
            "schedule": schedules.get(p, {}),
        })

    events = f_events.result()

    builds = f_builds.result()

    return {"now_ms": now_ms, "region": REGION, "stack": STACK_NAME,
            "data_bucket": DATA_BUCKET, "data_prefix": DATA_PREFIX,
            "live_tasks": sorted(live), "live_error": live_error,
            "log_group": LOG_GROUP, "pipelines": pipelines,
            "stack_events": events, "builds": builds}


# {state}_{parameter}_{YYYYMMDD}.tif
ASSET_RE = re.compile(r"^(?P<state>.+?)_(?P<param>[^_]+)_(?P<date>\d{8})\.(tif|geojson|pmtiles)$")

# What the scheduled pipelines write. The bucket also holds historical and
# scratch folders (lst_old, era5_new_16, zarr_test, ...) that are not ours.
# "S3 uploaded: <key> (12.3 MB in 0.4s)" and "S3 skip (exists): <key>".
# A re-run of an already-complete month logs only skips, so a file list built
# from uploads alone would wrongly look empty.
UPLOAD_RE = re.compile(
    r"S3 (?P<action>uploaded|skip \(exists\)): (?P<key>\S+?)(?: \((?P<mb>[\d.]+) MB)?(?:\s|$)")

KEY_LAYERS = {
    "lst", "soilm",
    # all nine Sentinel-2 indices, not just ndvi - the rest were written to S3
    # but filtered out of Coverage because this list only had the first one
    "ndvi", "ndwi", "ndre", "ndmi", "mndwi", "savi", "bsi", "evi", "lai",
    "no2", "co", "o3", "so2", "ch4", "hcho", "cloud", "aeri",
    "avgtemperature", "mintemperature", "maxtemperature", "totprecipitation",
    "avgpressure", "minpressure", "maxpressure",
    "avgrelhumidity", "minrelhumidity", "maxrelhumidity",
    "avgwindspeed", "minwindspeed", "maxwindspeed",
    "fireevents",
}


def _layers():
    """Parameter folders under the data prefix, e.g. ndvi, lst, soilm."""
    resp = s3.list_objects_v2(Bucket=DATA_BUCKET, Prefix=f"{DATA_PREFIX}/", Delimiter="/")
    skip = {"raster", "VECTOR", "zarr"}      # cross-parameter folders, not layers
    out = []
    for cp in resp.get("CommonPrefixes", []):
        name = cp["Prefix"].rstrip("/").split("/")[-1]
        if name not in skip:
            out.append(name)
    return sorted(out)


def _coverage_index():
    """Month-by-month coverage for every layer, from the shared raster/ folder.

    Per-layer RASTER_4326 prefixes only hold what recent runs wrote - one month -
    so history has to come from raster/, which mixes every layer and date and runs
    to ~116k objects. That is a 30s scan, so it is cached hard and shared.
    """
    idx = {}
    token = None
    for _ in range(200):
        kw = {"Bucket": DATA_BUCKET, "Prefix": f"{DATA_PREFIX}/raster/", "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for obj in resp.get("Contents", []):
            m = ASSET_RE.match(obj["Key"].rsplit("/", 1)[-1])
            if not m:
                continue
            layer = idx.setdefault(m.group("param"), {})
            month = layer.setdefault(m.group("date"), {"states": set(), "bytes": 0})
            month["states"].add(m.group("state"))
            month["bytes"] += obj["Size"]
        token = resp.get("NextContinuationToken")
        if not token:
            break
    return idx


def _load_index():
    """Read the precomputed coverage index from S3.

    The scan itself takes ~30s, and API Gateway caps an integration at 30s no
    matter what the Lambda timeout is, so it can never run inside a request.
    A scheduled invocation builds it; requests only read the result.
    """
    obj = s3.get_object(Bucket=CONFIG_BUCKET, Key=COVERAGE_KEY)
    raw = json.loads(obj["Body"].read())
    return {layer: {d: {"states": set(v["states"]), "bytes": v["bytes"]}
                    for d, v in months.items()}
            for layer, months in raw["layers"].items()}, raw.get("built_ms")


def _build_and_store_index():
    idx = _coverage_index()
    payload = {"built_ms": int(_time.time() * 1000),
               "layers": {layer: {d: {"states": sorted(v["states"]), "bytes": v["bytes"]}
                                  for d, v in months.items()}
                          for layer, months in idx.items()}}
    s3.put_object(Bucket=CONFIG_BUCKET, Key=COVERAGE_KEY,
                  Body=json.dumps(payload).encode(), ContentType="application/json")
    return {"layers": len(payload["layers"]), "built_ms": payload["built_ms"]}


def _index_or_fallback():
    """Precomputed index if present, else per-layer prefixes (latest month only)."""
    try:
        return _cached("cov", COVERAGE_TTL, _load_index)
    except Exception:
        return None, None


def _coverage_from_index(layer, months=6):
    idx, _built = _index_or_fallback()
    if idx is None:
        return _coverage(layer, months)          # index not built yet
    by_date = idx.get(layer, {})
    recent = sorted(by_date, reverse=True)[:months]
    return {"layer": layer, "expected_states": 36,
            "months": [{"date": d, "count": len(by_date[d]["states"]),
                        "states": sorted(by_date[d]["states"]),
                        "bytes": by_date[d]["bytes"]} for d in recent]}


def _coverage(layer, months=6):
    """Which states have a raster for which month, for one layer.

    Read from <layer>/RASTER_4326/, which holds exactly one object per
    state-month - far cheaper than walking the shared raster/ folder that mixes
    every parameter and date together.
    """
    prefix = f"{DATA_PREFIX}/{layer}/RASTER_4326/"
    by_date, sizes, token = {}, {}, None
    for _ in range(40):                      # bounded: ~36 states x history
        kw = {"Bucket": DATA_BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for obj in resp.get("Contents", []):
            m = ASSET_RE.match(obj["Key"].split("/")[-1])
            if not m:
                continue
            d = m.group("date")
            by_date.setdefault(d, set()).add(m.group("state"))
            sizes[d] = sizes.get(d, 0) + obj["Size"]
        token = resp.get("NextContinuationToken")
        if not token:
            break
    recent = sorted(by_date, reverse=True)[:months]
    return {
        "layer": layer,
        "months": [{"date": d, "states": sorted(by_date[d]),
                    "count": len(by_date[d]), "bytes": sizes.get(d, 0)}
                   for d in recent],
        "expected_states": 36,
    }


def _search(query, limit=300):
    """Substring search over object keys under the data prefix.

    S3 has no server-side search, so this pages keys and filters locally. Bounded
    by page count so a broad query cannot run the Lambda out of time.
    """
    q, out, token = query.lower().strip(), [], None
    for _ in range(60):
        kw = {"Bucket": DATA_BUCKET, "Prefix": f"{DATA_PREFIX}/", "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for obj in resp.get("Contents", []):
            if q in obj["Key"].lower():
                out.append({"key": obj["Key"], "size": obj["Size"],
                            "modified": int(obj["LastModified"].timestamp() * 1000)})
                if len(out) >= limit:
                    return {"results": out, "truncated": True}
        token = resp.get("NextContinuationToken")
        if not token:
            break
    return {"results": out, "truncated": False}


def _browse(prefix, limit=1000):
    """One level of the object tree: child folders and the objects beside them."""
    prefix = (prefix or f"{DATA_PREFIX}/").lstrip("/")
    if not prefix.startswith(DATA_PREFIX):
        prefix = f"{DATA_PREFIX}/"
    resp = s3.list_objects_v2(Bucket=DATA_BUCKET, Prefix=prefix,
                              Delimiter="/", MaxKeys=limit)
    return {
        "prefix": prefix,
        "folders": [c["Prefix"] for c in resp.get("CommonPrefixes", [])],
        "objects": [{"key": o["Key"], "size": o["Size"],
                     "modified": int(o["LastModified"].timestamp() * 1000)}
                    for o in resp.get("Contents", []) if o["Key"] != prefix],
        "truncated": resp.get("IsTruncated", False),
    }


def _presign(key, seconds=3600):
    """Presigned GET. PMTiles reads via HTTP range requests, which these support,
    so MapLibre can render straight out of the private bucket."""
    if not key.startswith(DATA_PREFIX):
        raise ValueError("key outside the data prefix")
    return {"key": key, "expires_in": seconds,
            "url": s3.generate_presigned_url(
                "get_object", Params={"Bucket": DATA_BUCKET, "Key": key},
                ExpiresIn=seconds)}


def _run_files(stream):
    """Objects a single run wrote, recovered from its own log lines."""
    files, token, seen = [], None, set()
    for _ in range(30):
        kw = {"logGroupName": LOG_GROUP, "logStreamName": stream, "limit": 1000}
        if token:
            kw["nextToken"] = token
        else:
            kw["startFromHead"] = True
        try:
            resp = logs.get_log_events(**kw)
        except logs.exceptions.ResourceNotFoundException:
            break
        events = resp.get("events", [])
        for ev in events:
            m = UPLOAD_RE.search(ev["message"])
            if m and m.group("key") not in seen:
                seen.add(m.group("key"))
                files.append({"key": m.group("key"),
                              "mb": float(m.group("mb") or 0),
                              "skipped": m.group("action").startswith("skip"),
                              "ts": ev["timestamp"]})
        nxt = resp.get("nextForwardToken")
        if not events or nxt == token:
            break
        token = nxt
    return {"stream": stream, "files": files, "count": len(files)}


CRON_OK = re.compile(r"^cron\([^)]{5,60}\)$")


def _run_task(pipeline, period=None, force=False, extra_args=None, shard=None):
    """Launch a pipeline on demand, every shard of it.

    The launch payload is read back off the schedule itself rather than rebuilt
    here, so a manual run is byte-identical to the scheduled one - same cluster,
    subnets, security group and shard overrides.
    """
    names = [x["Name"] for x in sched.list_schedules(
        NamePrefix=f"dicra-etl-{pipeline}").get("Schedules", [])
        if re.fullmatch(rf"dicra-etl-{re.escape(pipeline)}(-\d+)?", x["Name"])]
    if not names:
        raise ValueError(f"no schedule found for {pipeline}")

    # A one-off run may target a single shard; the schedules are never modified.
    if shard is not None:
        want = f"dicra-etl-{pipeline}-{shard}"
        names = [n for n in names if n == want] or [n for n in names if n == f"dicra-etl-{pipeline}"]
        if not names:
            raise ValueError(f"no shard {shard} for {pipeline}")

    argv = shlex.split(extra_args) if extra_args else []
    if any(a.startswith("-") is False and "/" in a for a in argv):
        raise ValueError("arguments must be flags for the runner, not paths")

    started = []
    for name in sorted(names):
        payload = json.loads(sched.get_schedule(Name=name)["Target"]["Input"])
        extra = []
        if period:
            extra.append({"Name": "PERIOD", "Value": period})
        if force:
            # without this a re-run skips every key that already exists
            extra.append({"Name": "FORCE_REFRESH", "Value": "1"})
        if extra:
            ov = payload.setdefault("Overrides", {}).setdefault("ContainerOverrides", [])
            if not ov:
                ov.append({"Name": "etl", "Environment": []})
            ov[0].setdefault("Environment", []).extend(extra)
        resp = ecs.run_task(
            cluster=payload["Cluster"],
            taskDefinition=payload["TaskDefinition"],
            count=payload.get("Count", 1),
            launchType=payload.get("LaunchType", "FARGATE"),
            platformVersion=payload.get("PlatformVersion", "LATEST"),
            networkConfiguration={"awsvpcConfiguration": {
                "subnets": payload["NetworkConfiguration"]["AwsvpcConfiguration"]["Subnets"],
                "securityGroups": payload["NetworkConfiguration"]["AwsvpcConfiguration"]["SecurityGroups"],
                "assignPublicIp": payload["NetworkConfiguration"]["AwsvpcConfiguration"]["AssignPublicIp"],
            }},
            overrides={"containerOverrides": [
                dict({"name": c["Name"],
                      "environment": [{"name": e["Name"], "value": e["Value"]}
                                      for e in c.get("Environment", [])]},
                     **({"command": argv} if argv else {}))
                for c in payload.get("Overrides", {}).get("ContainerOverrides", [])]},
        )
        failures = resp.get("failures") or []
        if failures:
            raise RuntimeError(f"{name}: {failures[0].get('reason')}")
        started += [t["taskArn"].split("/")[-1] for t in resp["tasks"]]
    return {"pipeline": pipeline, "started": started, "count": len(started),
            "period": period or "previous", "force_refresh": bool(force),
            "args": argv, "shard": shard}


def _set_cron(pipeline, cron, state):
    """Repoint every schedule of one pipeline, shards included.

    UpdateSchedule replaces the whole definition, so each schedule is read back
    and rewritten with only the two fields changed - otherwise the ECS target
    and its shard override would be wiped.
    """
    if cron and not CRON_OK.match(cron):
        raise ValueError("expected a cron(...) expression")
    if state and state not in ("ENABLED", "DISABLED"):
        raise ValueError("state must be ENABLED or DISABLED")

    names = [s["Name"] for s in sched.list_schedules(
        NamePrefix=f"dicra-etl-{pipeline}").get("Schedules", [])
        if re.fullmatch(rf"dicra-etl-{re.escape(pipeline)}(-\d+)?", s["Name"])]
    if not names:
        raise ValueError(f"no schedules for {pipeline}")

    updated = []
    for name in names:
        cur = sched.get_schedule(Name=name)
        sched.update_schedule(
            Name=name,
            GroupName=cur.get("GroupName", "default"),
            ScheduleExpression=cron or cur["ScheduleExpression"],
            ScheduleExpressionTimezone=cur.get("ScheduleExpressionTimezone", "UTC"),
            State=state or cur["State"],
            FlexibleTimeWindow=cur["FlexibleTimeWindow"],
            Target=cur["Target"],
            Description=cur.get("Description", ""),
        )
        updated.append(name)
    return {"pipeline": pipeline, "updated": updated,
            "cron": cron, "state": state,
            "warning": "CloudFormation owns these schedules - the next "
                       "infra/deploy.sh will reset this unless template.yaml "
                       "is changed to match."}


def _tail(stream, token, group, from_end=False, start_ms=None, end_ms=None):
    """Page a log stream forward.

    from_end starts at the newest events instead of the beginning, so a run with
    tens of thousands of lines can be joined at the tail without paging through
    all of it first. The returned token still moves forward from there.
    """
    kwargs = {"logGroupName": group, "logStreamName": stream, "limit": 500}
    # A time window always reads forward from its start, so paging stays in range.
    if start_ms:
        kwargs["startTime"] = start_ms
    if end_ms:
        kwargs["endTime"] = end_ms
    if token:
        kwargs["nextToken"] = token
    else:
        kwargs["startFromHead"] = True if (start_ms or end_ms) else not from_end
    try:
        resp = logs.get_log_events(**kwargs)
    except logs.exceptions.ResourceNotFoundException:
        return {"events": [], "token": token, "missing": True}
    return {
        "events": [{"ts": e["timestamp"], "msg": e["message"]} for e in resp["events"]],
        "token": resp.get("nextForwardToken"),
    }


def handler(event, context):
    # Scheduled invocation: rebuild the coverage index into S3. No HTTP involved,
    # so the 30s API Gateway ceiling does not apply.
    if event.get("action") == "reindex":
        return _build_and_store_index()

    qs = event.get("queryStringParameters") or {}
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    method = ((event.get("requestContext") or {}).get("http") or {}).get("method", "GET")

    if qs.get("api") == "logo":
        name = qs.get("name", "")
        if name not in ("dicra", "nabard", "misteo"):
            return {"statusCode": 404, "headers": {"content-type": "text/plain"},
                    "body": "no such logo"}
        try:
            body = s3.get_object(Bucket=CONFIG_BUCKET,
                                 Key=f"assets/{name}.svg")["Body"].read().decode()
        except Exception:
            return {"statusCode": 404, "headers": {"content-type": "text/plain"},
                    "body": "logo not uploaded"}
        # These marks are supplied as white-on-transparent, which is invisible on
        # a light page. Recolour at the source rather than filtering in CSS, so
        # the served file is actually correct for the background it lands on.
        ink = qs.get("ink", "")
        if re.fullmatch(r"#[0-9a-fA-F]{3,8}", ink or ""):
            body = re.sub(r'(?<=[:"\'])\s*white\s*(?=["\';])', ink, body)
            body = body.replace('="white"', f'="{ink}"').replace(":white;", f":{ink};")
            body = body.replace("#ffffff", ink).replace("#fff\"", ink + '"')
        return {"statusCode": 200,
                "headers": {"content-type": "image/svg+xml",
                            "cache-control": "public, max-age=86400"},
                "body": body}

    # Sign in: exchange the shared secret for a signed, HttpOnly session cookie
    # so the secret stops travelling in URLs, history and referrers.
    if qs.get("api") == "login" and method == "POST":
        if not hmac.compare_digest(qs.get("password", ""), TOKEN):
            return {"statusCode": 401, "headers": {"content-type": "application/json"},
                    "body": json.dumps({"error": "wrong password"})}
        expiry = int((_time.time() + SESSION_HOURS * 3600) * 1000)
        return {"statusCode": 200,
                "headers": {"content-type": "application/json"},
                "cookies": [f"{COOKIE}={_sign(expiry)}; Max-Age={SESSION_HOURS * 3600}; "
                            f"Path=/; HttpOnly; Secure; SameSite=Strict"],
                "body": json.dumps({"ok": True, "expires_ms": expiry})}

    if qs.get("api") == "logout":
        return {"statusCode": 200, "headers": {"content-type": "application/json"},
                "cookies": [f"{COOKIE}=; Max-Age=0; Path=/; HttpOnly; Secure; SameSite=Strict"],
                "body": json.dumps({"ok": True})}

    cookie_header = "; ".join(event.get("cookies") or []) or headers.get("cookie", "")
    authed = _valid_session(cookie_header)
    # The ?t= form stays for CLI and scripted access; browsers use the cookie.
    if not authed:
        supplied = qs.get("t") or headers.get("x-dashboard-token") or ""
        authed = bool(supplied) and hmac.compare_digest(supplied, TOKEN)

    if not authed:
        if qs.get("api"):
            return {"statusCode": 401, "headers": {"content-type": "application/json"},
                    "body": json.dumps({"error": "unauthorized"})}
        return {"statusCode": 200,
                "headers": {"content-type": "text/html; charset=utf-8",
                            "cache-control": "no-store"},
                "body": LOGIN}

    api = qs.get("api")
    try:
        # Writes are POST-only so a pasted or prefetched URL cannot change a schedule.
        if api == "runtask":
            if method != "POST":
                return {"statusCode": 405, "headers": {"content-type": "application/json"},
                        "body": json.dumps({"error": "use POST"})}
            body = _run_task(qs["pipeline"], qs.get("period"),
                             force=qs.get("force") == "1",
                             extra_args=qs.get("args"),
                             shard=int(qs["shard"]) if qs.get("shard") not in (None, "") else None)
            return {"statusCode": 200,
                    "headers": {"content-type": "application/json", "cache-control": "no-store"},
                    "body": json.dumps(body)}
        if api == "setcron":
            if method != "POST":
                return {"statusCode": 405, "headers": {"content-type": "application/json"},
                        "body": json.dumps({"error": "use POST"})}
            body = _set_cron(qs["pipeline"], qs.get("cron"), qs.get("state"))
            return {"statusCode": 200,
                    "headers": {"content-type": "application/json", "cache-control": "no-store"},
                    "body": json.dumps(body)}
        if api == "state":
            body = _cached("state", STATE_TTL, _collect_state)
        elif api == "layers":
            body = {"bucket": DATA_BUCKET, "prefix": DATA_PREFIX, "layers": _layers()}
        elif api == "data":
            idx, built = _index_or_fallback()
            if idx is None:
                wanted = [l for l in _layers() if l in KEY_LAYERS]
                body = {"bucket": DATA_BUCKET, "prefix": DATA_PREFIX, "index_built_ms": None,
                        "layers": [_coverage(l, months=3) for l in wanted]}
            else:
                wanted = sorted(l for l in idx if l in KEY_LAYERS)
                body = {"bucket": DATA_BUCKET, "prefix": DATA_PREFIX, "index_built_ms": built,
                        "layers": [_coverage_from_index(l, months=4) for l in wanted]}
        elif api == "coverage":
            body = _coverage_from_index(qs["layer"])
        elif api == "search":
            body = _search(qs.get("q", ""))
        elif api == "browse":
            body = _browse(qs.get("prefix"))
        elif api == "presign":
            body = _presign(qs["key"])
        elif api == "runfiles":
            body = _run_files(qs["stream"])
        elif api == "logs":
            body = _tail(qs["stream"], qs.get("token"),
                         BUILD_LOG_GROUP if qs.get("group") == "build" else LOG_GROUP,
                         from_end=qs.get("tail") == "1",
                         start_ms=int(qs["from"]) if qs.get("from") else None,
                         end_ms=int(qs["to"]) if qs.get("to") else None)
        else:
            return {"statusCode": 200,
                    "headers": {"content-type": "text/html; charset=utf-8",
                                "cache-control": "no-store"},
                    "body": PAGE}
    except Exception as exc:
        return {"statusCode": 500, "headers": {"content-type": "application/json"},
                "body": json.dumps({"error": str(exc)})}

    return {"statusCode": 200,
            "headers": {"content-type": "application/json", "cache-control": "no-store"},
            "body": json.dumps(body)}

