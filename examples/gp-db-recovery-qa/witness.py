#!/usr/bin/env python3
"""Record acknowledged fixture writes and verify their durable readback."""

import argparse
import collections
import hashlib
import http.client
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


class StayOnEndpoint(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


HTTP = urllib.request.build_opener(StayOnEndpoint())
TIMEOUT = 4


def marker_id(value):
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,95}", value):
        raise argparse.ArgumentTypeError("use a marker ID of 1–96 lowercase letters, digits and hyphens")
    return value


def endpoint(value):
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.query or parsed.fragment or parsed.username:
        raise argparse.ArgumentTypeError("use an HTTP(S) fixture base URL without credentials, query or fragment")
    return value.rstrip("/")


def marker(marker_id):
    return {"id": marker_id, "value": hashlib.sha256(marker_id.encode()).hexdigest()}


def request(base, path, *, value=None):
    data = None if value is None else json.dumps({"value": value}).encode()
    request = urllib.request.Request(
        base + path,
        data=data,
        method="GET" if data is None else "PUT",
        headers={"Accept": "application/json", "Content-Type": "application/json"},
    )
    try:
        response = HTTP.open(request, timeout=TIMEOUT)
    except urllib.error.HTTPError as error:
        response = error
    except (OSError, http.client.HTTPException):
        return None, None
    try:
        with response:
            if response.headers.get_content_type() != "application/json":
                return response.code, None
            return response.code, json.loads(response.read(4096))
    except (OSError, http.client.HTTPException):
        return None, None
    except ValueError:
        return response.code, None


def read(base, expected, *, present=True):
    status, actual = request(base, "/markers/" + expected["id"])
    expected_status = 200
    if not present:
        expected_status, expected = 404, {"id": expected["id"], "present": False}
    if status != expected_status or actual != expected:
        state = "present" if present else "absent"
        raise ValueError(f"{expected['id']} should be {state}, got HTTP {status}")


def inspect(base):
    status, result = request(base, "/ready")
    if status != 200 or not valid_location(result):
        raise ValueError(f"expected a writable primary, got HTTP {status}")
    return result


def valid_location(value):
    return isinstance(value, dict) and all(
        isinstance(value.get(key), str) and value[key] for key in ("database", "primary")
    )


def valid_write_acknowledgement(status, actual, expected):
    return (
        status == 200
        and valid_location(actual)
        and actual.keys() == expected.keys() | {"database", "primary"}
        and all(actual[key] == value for key, value in expected.items())
    )


def seed(args):
    expected = marker(args.id)
    status, actual = request(args.url, "/markers/" + args.id, value=expected["value"])
    if not valid_write_acknowledgement(status, actual, expected):
        raise ValueError(f"seed write did not acknowledge {args.id}, got HTTP {status}")
    read(args.url, expected)
    print(json.dumps(actual))


def watch(args):
    if not 0 < args.seconds <= 3600 or not 0.1 <= args.interval <= args.seconds:
        raise ValueError("use a duration up to 3600 seconds and an interval of at least 0.1 seconds")
    run = uuid.uuid4().hex
    counter = 1
    deadline = time.monotonic() + args.seconds
    with open(args.log, "x", encoding="utf-8") as log:
        while time.monotonic() < deadline:
            started = time.monotonic()
            sent_at = time.time()
            expected = marker(f"{args.prefix}-{run}-{counter}")
            status, response = request(args.url, "/markers/" + expected["id"], value=expected["value"])
            acknowledged = valid_write_acknowledgement(status, response, expected)
            sample = {
                **expected,
                "url": args.url,
                "sent_at": sent_at,
                "finished_at": time.time(),
                "status": status,
                "acknowledged": acknowledged,
            }
            if acknowledged:
                sample.update(database=response["database"], primary=response["primary"])
            log.write(json.dumps(sample) + "\n")
            log.flush()
            if acknowledged:
                counter += 1
            elif status is not None and status < 500:
                raise ValueError(f"unexpected HTTP {status} for {expected['id']}")
            time.sleep(max(0, min(deadline, started + args.interval) - time.monotonic()))
    if counter == 1:
        raise ValueError("witness ended without an acknowledged write")
    print(json.dumps({"acknowledged": counter - 1, "log": args.log, "run": run}))


def acknowledgements(log_path, base, database):
    records = []
    seen = set()
    with open(log_path, encoding="utf-8") as log:
        for line in log:
            record = json.loads(line)
            identity = marker_id(record["id"])
            if record["url"] != base or record["value"] != marker(identity)["value"]:
                raise ValueError("write log does not match the endpoint or marker")
            if type(record["acknowledged"]) is not bool:
                raise ValueError("write log has an invalid acknowledgement")
            if not record["acknowledged"]:
                continue
            if record["status"] != 200 or identity in seen or not valid_location(record):
                raise ValueError("write log has an inconsistent acknowledgement")
            if record["database"] != database:
                raise ValueError(f"write {identity} acknowledged by unexpected database {record['database']!r}")
            sent_at, finished_at = record["sent_at"], record["finished_at"]
            if not math.isfinite(sent_at) or not math.isfinite(finished_at) or sent_at > finished_at or (
                records and sent_at < records[-1]["finished_at"]
            ):
                raise ValueError("write log has invalid acknowledgement times")
            seen.add(identity)
            records.append(record)
    return records


def acknowledgement_window(records, window, previous_primary, current_primary):
    times = [record["finished_at"] for record in records]
    if not window:
        return times
    start, end = window
    if not math.isfinite(start) or not math.isfinite(end) or start >= end:
        raise ValueError("the cutover window must use ascending Unix seconds")
    before = [record for record in records if record["finished_at"] <= start]
    after = [record for record in records if record["sent_at"] >= end]
    if not before or not after:
        raise ValueError("write acknowledgements do not bracket the requested cutover window")
    if any(record["primary"] != current_primary for record in after):
        raise ValueError("a write sent after cutover acknowledged on a primary other than the serving primary")
    if previous_primary is not None:
        if any(record["primary"] != previous_primary for record in before):
            raise ValueError("a write acknowledged before cutover came from a primary other than the previous primary")
        if any(record["primary"] not in (previous_primary, current_primary) for record in records):
            raise ValueError("a write acknowledged on an unknown primary")
    # A request intersecting the window may have started on the old primary.
    # Response arrival order alone does not establish writer order at the database.
    lower, upper = before[-1]["finished_at"], after[0]["finished_at"]
    return [value for value in times if lower <= value <= upper]


def verify(args):
    limit = args.max_ack_gap_seconds
    if limit is not None:
        if not math.isfinite(limit) or limit <= 0:
            raise ValueError("maximum acknowledgement gap must be finite and positive")
        if not args.ack_log:
            raise ValueError("maximum acknowledgement gap requires an acknowledgement log")
    current = inspect(args.url)
    if args.same_primary_as:
        other = inspect(args.same_primary_as)
        if current["primary"] != other["primary"] or current["database"] == other["database"]:
            raise ValueError(f"expected different databases on one primary, got {current!r} and {other!r}")
    if args.different_primary_from == current["primary"]:
        raise ValueError("fixture still sees the previous primary")
    if args.rewind_acknowledged and not (args.ack_log and args.cover_window and args.different_primary_from):
        raise ValueError("rewind verification requires an acknowledgement log, cutover window and previous primary")
    expected = {identity: marker(identity) for identity in args.present}
    absent = set(args.absent)
    rewound = set()
    records = []
    if args.ack_log:
        if args.min_acks < 1:
            raise ValueError("the acknowledgement minimum must be positive")
        records = acknowledgements(args.ack_log, args.url, current["database"])
        if len(records) < args.min_acks:
            raise ValueError(f"expected at least {args.min_acks} acknowledgements, found {len(records)}")
        for record in records:
            identity = record["id"]
            if args.rewind_acknowledged and record["primary"] == args.different_primary_from:
                rewound.add(identity)
            else:
                expected[identity] = marker(identity)
    times = acknowledgement_window(records, args.cover_window, args.different_primary_from, current["primary"])
    if limit is not None and len(times) < 2:
        raise ValueError("maximum acknowledgement gap requires at least two acknowledgements")
    absent.update(rewound)
    if not expected:
        raise ValueError("verify at least one present marker or write log")
    if expected.keys() & absent:
        raise ValueError("a marker cannot be both present and absent")

    for row in expected.values():
        read(args.url, row)
    for identity in sorted(absent):
        read(args.url, marker(identity), present=False)
    if inspect(args.url) != current:
        raise ValueError("primary changed during readback")
    gap = max((after - before for before, after in zip(times, times[1:])), default=0)
    if limit is not None and gap > limit:
        raise ValueError(f"maximum acknowledgement gap of {gap:.6g}s exceeded the approved {limit:.6g}s")
    counts = collections.Counter(record["primary"] for record in records)
    print(json.dumps({
        **current, "present": len(expected), "absent": len(absent), "rewound_acknowledgements": len(rewound),
        "acknowledgements_by_primary": counts, "max_ack_gap_seconds": gap,
    }))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("inspect", "seed", "watch", "verify"):
        commands.add_parser(command).add_argument("url", type=endpoint)
    commands.choices["seed"].add_argument("id", type=marker_id)
    observer = commands.choices["watch"]
    observer.add_argument("--log", required=True)
    observer.add_argument("--prefix", choices=("app", "reporting"), required=True)
    observer.add_argument("--seconds", type=float, required=True)
    observer.add_argument("--interval", type=float, default=1)
    verifier = commands.choices["verify"]
    verifier.add_argument("--present", action="append", type=marker_id, default=[])
    verifier.add_argument("--absent", action="append", type=marker_id, default=[])
    verifier.add_argument("--ack-log")
    verifier.add_argument("--min-acks", type=int, default=1)
    verifier.add_argument("--cover-window", type=float, nargs=2, metavar=("START", "END"))
    verifier.add_argument("--max-ack-gap-seconds", type=float, help="fail if the measured gap exceeds this budget")
    verifier.add_argument("--same-primary-as", type=endpoint)
    verifier.add_argument("--different-primary-from")
    verifier.add_argument(
        "--rewind-acknowledged", action="store_true",
        help="expect writes acknowledged by the previous primary after the recovery point to be absent",
    )
    args = parser.parse_args()
    try:
        if args.command == "inspect":
            print(json.dumps(inspect(args.url)))
        elif args.command == "seed":
            seed(args)
        elif args.command == "watch":
            watch(args)
        else:
            verify(args)
    except (ValueError, KeyError, TypeError, OSError, argparse.ArgumentTypeError) as error:
        sys.exit(f"witness failed: {error}")


if __name__ == "__main__":
    main()
