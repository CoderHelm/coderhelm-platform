"""A line is read for its own level and shape before its words: normal
output (written at INFO, aws-cli transfer progress, metrics records) is never
a finding, and findings made from it close on the next analysis.

Every line here is invented."""

import re
import unittest
from datetime import datetime, timedelta, timezone

from test_log_analyzer import h
from test_log_attribution import Patch, Table

import levels as L
import lifecycle

NOW_DT = datetime(2030, 1, 8, 12, 0, tzinfo=timezone.utc)
REQ = "4f1c2b7e-9a10-4c55-8d2e-0b6f3a1e7c90"

# A CDK BucketDeployment custom resource: its request, the sync it runs, and
# the aws-cli output, uploading files whose names say "error".
DEPLOY_REQUEST = (
    f"[INFO]\t2030-01-08T11:00:00.000Z\t{REQ}\t%7B%27RequestType%27%3A%20%27Update%27%2C%20"
    "%27ServiceToken%27%3A%20%27arn%3Aaws%3Alambda%3Aus-east-1%3A000000000000%3Afunction%3A"
    "shop-site-CustomCDKBucketDeployment-AbCdEf%27%7D\n"
)
DEPLOY_SYNC = (
    f"[INFO]\t2030-01-08T11:00:05.000Z\t{REQ}\t| aws s3%20sync%20--exclude%20%2A%20--include%20"
    "errors/404.html%20/tmp/tmpabc123/contents%20s3%3A//shop-site-docs/\n"
)
DEPLOY_PROGRESS = (
    "Completed 14.0 KiB/~14.0 KiB (95.5 KiB/s) with ~1 file(s) remaining (calculating...)\r"
    "upload: ../../tmp/tmpabc123/contents/errors/404.html to s3://shop-site-docs/errors/404.html\n"
)
DEPLOY_PROGRESS_MANY = (
    "Completed 1.2 KiB/9.2 KiB (2.3 KiB/s) with 3 file(s) remaining\r"
    "Completed 4.6 KiB/9.2 KiB (8.1 KiB/s) with 2 file(s) remaining\r"
    "upload: ./assets/ErrorBoundary-3f2a.js to s3://shop-site-app/assets/ErrorBoundary-3f2a.js\n"
)
DEPLOY_COPY = "copy: s3://shop-site-staging/api/errors.md to s3://shop-site-docs/api/errors.md\n"
DEPLOY_FAILED = (
    "Completed 1.2 KiB/9.2 KiB (2.3 KiB/s) with 3 file(s) remaining\r"
    "upload failed: ./errors/500.html to s3://shop-site-docs/errors/500.html An error occurred "
    "(AccessDenied) when calling the PutObject operation: Access Denied\n"
)
DEPLOY_FATAL = "fatal error: An error occurred (NoSuchBucket) when calling the ListObjectsV2 operation\n"

# A log analyzer and a cleanup job saying what they did, at INFO.
ANALYZER_SPIKE = (
    f"[INFO]\t2030-01-08T11:30:00.000Z\t{REQ}\tTEAM#example/000000000000: error spike in "
    "/aws/lambda/shop-api; analyzing now\n"
)
ANALYZER_DROPPED = (
    f"[INFO]\t2030-01-08T11:10:00.000Z\t{REQ}\tDropped 'Container records matched as errors': "
    "no log group has '{Version:0,Type:Container,ContainerName:' lines\n"
)
CLEANUP_INFO = f"[INFO]\t2030-01-08T11:15:00.000Z\t{REQ}\tMarked 2 stuck runs failed (timed out, error state)\n"

# A Container Insights performance record and an embedded metric record.
PERF_RECORD = (
    '{"Version":"0","Type":"Container","ContainerName":"error-worker","TaskId":"0a1b2c",'
    '"CpuUtilized":12.5,"MemoryUtilized":256,"Timestamp":1893456000000}'
)
PERF_LITERAL = "{Version:0,Type:Container,ContainerName:"
EMF_RECORD = (
    '{"_aws":{"Timestamp":1893456000000,"CloudWatchMetrics":[{"Namespace":"Shop","Dimensions":'
    '[["Service"]],"Metrics":[{"Name":"errors","Unit":"Count"}]}]},"Service":"api","errors":0}'
)

# A telemetry collector's failed export: written at error, and it is one.
COLLECTOR_EXPORT = (
    "2030-01-08T03:40:00.000Z\terror\tinternal/base_exporter.go:90\tExporting failed. Rejecting data.\t"
    '{"error": "operation error CloudWatch Logs: PutLogEvents, https response error StatusCode: 0, '
    'RequestID: , canceled, context deadline exceeded", "rejected_items": 12}'
)

NORMAL = {
    "deploy request": DEPLOY_REQUEST,
    "deploy sync command": DEPLOY_SYNC,
    "aws-cli progress and upload": DEPLOY_PROGRESS,
    "aws-cli progress, many": DEPLOY_PROGRESS_MANY,
    "aws-cli progress literal": "Completed 1.2 KiB/9.2 KiB",
    "aws-cli copy": DEPLOY_COPY,
    "analyzer spike note": ANALYZER_SPIKE,
    "analyzer dropped note": ANALYZER_DROPPED,
    "cleanup job note": CLEANUP_INFO,
    "container insights record": PERF_RECORD,
    "container insights literal": PERF_LITERAL,
    "embedded metric record": EMF_RECORD,
    "node lambda info": f"2030-01-08T11:00:00.000Z\t{REQ}\tINFO\tretrying after error budget check\n",
    "rust tracing info": "2030-01-08T11:00:00.123456Z  INFO shop::jobs: error queue drained\n",
    "python logging info": "2030-01-08 11:00:00,123 INFO shop.jobs: 0 errors in batch\n",
    "zap info": "2030-01-08T11:00:00.000Z\tinfo\tserver/errors.go:12\terror page cache warmed\n",
    "json info": '{"timestamp":"2030-01-08T11:00:00Z","level":"INFO","message":"Skipped","error":"not found"}',
    "logfmt debug": 'time=2030-01-08T11:00:00Z level=debug msg="error handler registered"',
}

PROBLEMS = {
    "aws-cli upload failed": DEPLOY_FAILED,
    "aws-cli fatal": DEPLOY_FATAL,
    "collector export": COLLECTOR_EXPORT,
    "python error": f"[ERROR]\t2030-01-08T11:00:00.000Z\t{REQ}\tModel reply was not a JSON array\n",
    "info with a python trace": (
        f"[INFO]\t2030-01-08T11:00:00.000Z\t{REQ}\tTraceback (most recent call last):\n"
        '  File "/var/task/app.py", line 3, in handler\nKeyError: \'id\'\n'
    ),
    "node info with a stack": (
        f"2030-01-08T11:00:00.000Z\t{REQ}\tINFO\tTypeError: x is undefined\n    at handler (/var/task/index.js:3:9)\n"
    ),
    "a message that says info": "Error: info missing for order 1234\n",
    "info as a word in an error": "2030-01-08T11:00:00Z load info for user failed, error 500\n",
    "rust tracing error": "2030-01-08T11:00:00.123456Z ERROR shop::jobs: payment call failed\n",
    "json error": '{"timestamp":"2030-01-08T11:00:00Z","level":"ERROR","message":"payment failed"}',
    "plain keyword": "Unhandled exception: connection reset by peer\n",
}


def insights_drops(line):
    """Whether the Insights filters (levels.QUERY_RULES) leave `line` out."""
    for drop, unless in L.QUERY_RULES:
        if re.search(drop, line) and not (unless and re.search(unless, line)):
            return True
    return False


class OwnLevel(unittest.TestCase):
    def test_normal_output_is_read_from_the_line_not_its_words(self):
        for name, line in NORMAL.items():
            with self.subTest(name):
                self.assertIsNotNone(L.normal_output(line), line)

    def test_problems_stay_evidence(self):
        for name, line in PROBLEMS.items():
            with self.subTest(name):
                self.assertIsNone(L.normal_output(line), line)

    def test_levels(self):
        self.assertEqual(L.own_level(ANALYZER_SPIKE), "info")
        self.assertEqual(L.own_level(COLLECTOR_EXPORT), "error")
        self.assertEqual(L.own_level(PROBLEMS["rust tracing error"]), "error")
        self.assertEqual(L.own_level(PROBLEMS["a message that says info"]), "error")
        self.assertIsNone(L.own_level(PROBLEMS["info as a word in an error"]))
        self.assertIsNone(L.own_level(PROBLEMS["plain keyword"]))

    def test_reasons_name_what_the_line_is(self):
        self.assertEqual(L.normal_output(ANALYZER_SPIKE), "logged at INFO")
        self.assertEqual(L.normal_output(DEPLOY_PROGRESS), "aws-cli transfer progress")
        self.assertEqual(L.normal_output(PERF_RECORD), "a metrics record")
        self.assertEqual(L.all_normal([DEPLOY_SYNC, DEPLOY_PROGRESS]), "logged at INFO and aws-cli transfer progress")
        self.assertIsNone(L.all_normal([DEPLOY_PROGRESS, DEPLOY_FAILED]))
        self.assertIsNone(L.all_normal([]))

    def test_insights_never_drops_a_line_python_keeps(self):
        # The queries' filters only save rows: anything they drop, the
        # Python check calls normal too.
        for name, line in {**NORMAL, **PROBLEMS}.items():
            with self.subTest(name):
                if insights_drops(line):
                    self.assertIsNotNone(L.normal_output(line))
        for name in ("python error", "info with a python trace", "node info with a stack", "aws-cli upload failed"):
            self.assertFalse(insights_drops(PROBLEMS[name]), name)
        for name in ("deploy request", "aws-cli progress and upload", "analyzer spike note", "container insights record"):
            self.assertTrue(insights_drops(NORMAL[name]), name)

    def test_word_queries_read_the_level_and_status_queries_do_not(self):
        by_name = {q["name"]: q for q in h.INSIGHTS_QUERIES}
        for name in ("lambda_errors", "general_errors", "ecs_crashes"):
            self.assertTrue(by_name[name].get("reads_level"), name)
            for f in L.QUERY_FILTERS:
                self.assertIn(f, by_name[name]["query"])
        # A 5xx answer written at INFO is still a 5xx.
        for name in ("api_gateway_5xx", "http_4xx_5xx"):
            self.assertFalse(by_name[name].get("reads_level"), name)
        # The old filter left out any line with "info" in it, errors too.
        self.assertNotIn("(info|debug", by_name["lambda_errors"]["query"])


def row(group, message, n=1):
    return {"@log": f"000000000000:{group}", "@logStream": "s1", "@message": message, "n": str(n)}


class Evidence(unittest.TestCase):
    def test_normal_rows_never_reach_the_evidence(self):
        deploy = "/aws/lambda/shop-site-CustomCDKBucketDeployment-AbCdEf"
        api = "/aws/lambda/shop-api"
        batches = [
            {"query_name": "general_errors", "log_groups": [deploy, api], "reads_level": True, "results": [
                row(deploy, DEPLOY_PROGRESS, 900), row(deploy, DEPLOY_SYNC, 4),
                row(deploy, DEPLOY_FAILED, 1), row(api, PROBLEMS["python error"], 7),
            ]},
            {"query_name": "http_4xx_5xx", "log_groups": [api], "reads_level": False, "results": [
                row(api, f'[INFO]\t2030-01-08T11:00:00.000Z\t{REQ}\t"GET /orders HTTP/1.1" 503', 3),
            ]},
        ]
        evidence = h.attribution.build_evidence(h.problem_rows(batches))
        messages = sorted(e["message"][:20] for e in evidence)
        self.assertEqual(len(evidence), 3, messages)
        self.assertFalse(any("Completed 21.8" in e["message"] for e in evidence))
        self.assertTrue(any("upload failed" in e["message"] for e in evidence))
        self.assertTrue(any("503" in e["message"] for e in evidence))
        # The raw rows are untouched (the secrets check reads them all).
        self.assertEqual(len(batches[0]["results"]), 4)


def finding(rec_id, samples=None, pattern="", status="pending", **kw):
    item = {
        "rec_id": rec_id, "sk": f"REC#{rec_id}", "status": status, "title": "t",
        "source_account_id": "000000000000", "source_log_group": "/aws/lambda/x",
        "error_pattern": pattern, "last_seen_at": (NOW_DT - timedelta(hours=2)).isoformat(),
    }
    if samples is not None:
        item["samples"] = [{"message": m} for m in samples]
    item.update(kw)
    return item


class CloseNormalOutput(unittest.TestCase):
    def test_findings_made_from_normal_output_close_on_the_next_analysis(self):
        table = Table()
        existing = [
            finding("deploy", [DEPLOY_PROGRESS, DEPLOY_PROGRESS_MANY], "Completed 1.2 KiB/9.2 KiB"),
            finding("request", [DEPLOY_REQUEST, DEPLOY_SYNC], "[INFO]"),
            finding("self", [ANALYZER_DROPPED], PERF_LITERAL),
            finding("cleanup", [CLEANUP_INFO], "Marked 2 stuck runs"),
            finding("literal-only", None, PERF_LITERAL),
            finding("real", [ANALYZER_SPIKE, PROBLEMS["python error"]], "error"),
            finding("collector", [COLLECTOR_EXPORT], "PutLogEvents, https response error"),
            finding("ignored", [ANALYZER_SPIKE], "error spike", status="dismissed"),
            finding("merged", [ANALYZER_SPIKE], "error spike", merged_into="other"),
        ]
        with Patch(aws_insights_table=table, emit_event=lambda *a, **k: None):
            closed = h.close_normal_output("TEAM#t", existing, NOW_DT)
        self.assertEqual(closed, 5)
        resolved = {u["Key"]["sk"] for u in table.updates}
        self.assertEqual(resolved, {"REC#deploy", "REC#request", "REC#self", "REC#cleanup", "REC#literal-only"})
        by_id = {i["rec_id"]: i for i in existing}
        self.assertEqual(by_id["deploy"]["status"], "resolved")
        self.assertIn("not an error", by_id["deploy"]["resolved_reason"])
        self.assertIn("aws-cli transfer progress", by_id["deploy"]["resolved_reason"])
        self.assertIn("logged at INFO", by_id["cleanup"]["resolved_reason"])
        for keep in ("real", "collector", "ignored", "merged"):
            self.assertNotEqual(by_id[keep]["status"], "resolved", keep)
        # Only while it is still open: the write is conditional.
        self.assertTrue(all(u["ConditionExpression"] == "#s = :pending" for u in table.updates))

    def test_a_closed_finding_is_left_out_of_the_quiet_sweep(self):
        table = Table()
        existing = [finding("deploy", [DEPLOY_PROGRESS], "Completed 1.2 KiB/9.2 KiB",
                            last_seen_at=(NOW_DT - timedelta(days=20)).isoformat())]
        with Patch(aws_insights_table=table, emit_event=lambda *a, **k: None):
            h.close_normal_output("TEAM#t", existing, NOW_DT)
            h.resolve_stale_recommendations("TEAM#t", existing, set(), NOW_DT)
        self.assertEqual(len(table.updates), 1)


class QuietGroup(unittest.TestCase):
    def test_a_finding_in_a_silent_group_still_resolves_after_its_quiet_period(self):
        # The group logged nothing since (a deploy-only function): the checks
        # can't say the error stopped, and the quiet period still runs.
        last = NOW_DT - timedelta(days=4)
        item = finding(
            "quiet", [PROBLEMS["python error"]], "Model reply was not",
            last_seen_at=last.isoformat(),
            daily_lines=[{"name": last.strftime("%Y-%m-%d"), "lines": 3}],
            activity=[
                {"at": last.isoformat(), "lines": 3, "scanned": 900, "minutes": 360},
                {"at": (last + timedelta(hours=6)).isoformat(), "lines": 0, "scanned": 0, "minutes": 360},
                {"at": (last + timedelta(hours=12)).isoformat(), "lines": 0, "scanned": 0, "minutes": 360},
            ],
        )
        self.assertEqual(lifecycle.activity_for(item)["state"], "unknown")
        self.assertEqual([i["rec_id"] for i in lifecycle.stale([item], set(), NOW_DT)], ["quiet"])
        table = Table()
        with Patch(aws_insights_table=table, emit_event=lambda *a, **k: None):
            h.resolve_stale_recommendations("TEAM#t", [item], set(), NOW_DT)
        self.assertEqual(item["status"], "resolved")
        self.assertIn("no new lines", item["resolved_reason"])


class Attribution(unittest.TestCase):
    def test_a_group_whose_matching_lines_are_info_is_not_credited(self):
        api, analyzer = "/aws/lambda/shop-api", "/aws/lambda/log-checker"
        lines = {
            api: f"[ERROR]\t2030-01-08T11:00:00.000Z\t{REQ}\terror spike threshold crossed in checkout\n",
            analyzer: ANALYZER_SPIKE,
        }

        def run(_cw, groups, _query, _s, _e, **_kw):
            return [
                {"@log": f"000000000000:{g}", "@logStream": "s1", "n": "4",
                 "first_ts": "2030-01-08 11:00:00.000", "last_ts": "2030-01-08 11:30:00.000",
                 "sample": lines[g]}
                for g in groups if g in lines
            ]

        evidence = [{
            "id": "e1", "account": "000000000000", "log_group": api, "message": lines[api], "count": 4,
            "scope": [api, analyzer], "queries": ["general_errors"], "streams": {"s1": 4},
            "first": None, "last": None,
        }]
        rec = {"title": "Error spikes in checkout", "severity": "warning", "evidence_ids": ["e1"],
               "error_pattern": "error spike", "summary": "", "suggested_action": ""}
        cands, failed = h.attribute_recommendations(object(), [rec], evidence, 0, 1, run=run)
        self.assertFalse(failed)
        self.assertEqual([c["log_group"] for c in cands], [api])


if __name__ == "__main__":
    unittest.main()
