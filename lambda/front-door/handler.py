"""The front door's key: what CloudFront adds to every request it forwards to
the API and the chat streams, so the gateway knows a request came through it.

Three jobs, all on this install's own parameters (<prefix>/origin/...):

- A CloudFormation custom resource (the hosted deployment): makes the key once
  and hands it to the distribution being deployed. Never logged, and never in
  a stack's outputs (NoEcho).
- `{"scope": "api" | "stream"}` from the gateway: does every distribution of
  that scope send the key right now? The gateway refuses a request without the
  key only after a yes, so an update or a rollback that takes the key off a
  distribution lets requests through instead of locking people out.
- Nothing else: it changes no distribution.
"""
import json
import os
import secrets
import time
import urllib.request

HEADER = "x-coderhelm-origin-key"
SCOPES = ("api", "stream")
# Answers from many gateway instances share one lookup.
FRESH_SECONDS = 10
_answers = {}


def client(name, **kw):
    import boto3
    from botocore.config import Config
    return boto3.client(name, config=Config(connect_timeout=2, read_timeout=3, retries={"max_attempts": 2}), **kw)


def prefix():
    return os.environ["ORIGIN_PARAMETERS"]


def parameter(ssm, name):
    try:
        return ssm.get_parameter(Name=prefix() + name, WithDecryption=True)["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        return None


def ensure_key(ssm):
    """The key: the one there is, or a new one (two callers at once keep the first)."""
    key = parameter(ssm, "key")
    if key:
        return key
    try:
        ssm.put_parameter(
            Name=prefix() + "key",
            Value=secrets.token_hex(32),
            Type="SecureString",
            Description="CoderHelm: the header CloudFront adds for the API and the chat streams",
        )
    except ssm.exceptions.ParameterAlreadyExists:
        pass
    key = parameter(ssm, "key")
    if not key:
        raise RuntimeError("the key was written but can't be read back")
    return key


def ours(origin):
    """An origin the gateway answers: the HTTP API or the streams' function URL."""
    host = origin.get("DomainName", "")
    return ".execute-api." in host or ".lambda-url." in host


def sends_key(distribution, key):
    """Is the distribution deployed everywhere, with the key on each of the gateway's origins?"""
    if distribution.get("Status") != "Deployed":
        return False
    config = distribution["DistributionConfig"]
    if not config.get("Enabled"):
        return False
    origins = [o for o in config["Origins"]["Items"] if ours(o)]
    if not origins:
        return False
    for o in origins:
        sent = {h["HeaderName"].lower(): h["HeaderValue"] for h in (o.get("CustomHeaders") or {}).get("Items") or []}
        if not secrets.compare_digest(sent.get(HEADER, ""), key):
            return False
    return True


def carries(scope, ssm=None, cloudfront=None, now=time.monotonic):
    if scope not in SCOPES:
        raise ValueError("scope is api or stream")
    at, answer = _answers.get(scope, (None, None))
    if at is not None and now() - at < FRESH_SECONDS:
        return answer
    ssm = ssm or client("ssm")
    key = parameter(ssm, "key")
    ids = [i for i in (parameter(ssm, scope + "-distributions") or "").split(",") if i.strip()]
    answer = False
    if key and ids:
        cloudfront = cloudfront or client("cloudfront")
        answer = all(sends_key(cloudfront.get_distribution(Id=i.strip())["Distribution"], key) for i in ids)
    _answers[scope] = (now(), answer)
    return answer


def custom_resource(event, ssm=None, put=None):
    """Create and Update give the key; Delete leaves it (another stack may still use it)."""
    physical = event.get("PhysicalResourceId") or "origin-key"
    body = {
        "Status": "SUCCESS",
        "PhysicalResourceId": physical,
        "StackId": event["StackId"],
        "RequestId": event["RequestId"],
        "LogicalResourceId": event["LogicalResourceId"],
        "NoEcho": True,
        "Data": {},
    }
    try:
        if event["RequestType"] != "Delete":
            body["Data"] = {"Value": ensure_key(ssm or client("ssm"))}
    except Exception as e:  # CloudFormation waits an hour for an answer that never comes
        body.update(Status="FAILED", Reason=f"The front door's key couldn't be made: {type(e).__name__}")
        print(json.dumps({"front_door": "failed", "error": type(e).__name__}))
    data = json.dumps(body).encode()
    if put:
        return put(event["ResponseURL"], data)
    req = urllib.request.Request(event["ResponseURL"], data=data, method="PUT", headers={"content-type": ""})
    urllib.request.urlopen(req, timeout=20).read()


def handler(event, _context):
    if "RequestType" in event:
        return custom_resource(event)
    return {"carries": carries(event.get("scope"))}
