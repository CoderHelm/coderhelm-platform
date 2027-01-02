"""The self-hosted firewall add-on (infra/lib/edge/addon.ts), run by the AWS
admin who creates its stack. It connects one install's CloudFront distribution
to the firewall and to the front door's key.

What it does to the distribution, and what it never does:

- It attaches our web ACL when the stack is created, or when the admin changes
  the stack's Attach setting, and only if nothing is attached. Never at any
  other time: a web ACL someone took off stays off, and one someone put there
  stays. When ours is no longer attached, it says so once, by email.
- It adds the key (a header) to the origins the gateway answers, and adds it
  again if an update took it off.
- Every change sends back the whole configuration it just read, web ACL
  included, on the condition that nobody changed it in between (CloudFront's
  ETag). If someone did, it reads again and decides again.
- When the stack is deleted it takes off the key, and the web ACL if it is ours.
"""
import json
import os
import secrets
import time
import urllib.request

HEADER = "x-coderhelm-origin-key"
TRIES = 6


class Problem(Exception):
    """Said to the admin as it is."""


def settings():
    e = os.environ
    return {
        "prefix": e["INSTALL"],
        "region": e["INSTALL_REGION"],
        "distribution": e["DISTRIBUTION_ID"],
        "web_acl": e["WEB_ACL_ARN"],
        "mode": e["ORIGIN_LOCK"],
        "topic": e["TOPIC_ARN"],
    }


class Addon:
    def __init__(self, s, cloudfront, ssm, sns, sleep=time.sleep):
        self.s, self.cloudfront, self.ssm, self.sns, self.sleep = s, cloudfront, ssm, sns, sleep
        self.root = f"/{s['prefix']}/origin/"

    # The install's parameters, in its own region.

    def read(self, name):
        try:
            return self.ssm.get_parameter(Name=self.root + name, WithDecryption=True)["Parameter"]["Value"]
        except self.ssm.exceptions.ParameterNotFound:
            return None

    def write(self, name, value, kind="String"):
        self.ssm.put_parameter(Name=self.root + name, Value=value, Type=kind, Overwrite=True)

    def forget(self, name):
        try:
            self.ssm.delete_parameter(Name=self.root + name)
        except self.ssm.exceptions.ParameterNotFound:
            pass

    # The distribution.

    def check_it_is_the_installs(self):
        d = self.cloudfront.get_distribution(Id=self.s["distribution"])["Distribution"]
        tags = self.cloudfront.list_tags_for_resource(Resource=d["ARN"])["Tags"]["Items"]
        if {"Key": "coderhelm:install", "Value": self.s["prefix"]} not in tags:
            raise Problem(f"Distribution {self.s['distribution']} isn't the CoderHelm install {self.s['prefix']}. Nothing was changed.")

    def change(self, edit):
        """Read, let `edit` change what was read, and write it back only if nobody else wrote meanwhile."""
        for n in range(TRIES):
            got = self.cloudfront.get_distribution_config(Id=self.s["distribution"])
            config = got["DistributionConfig"]
            if not edit(config):
                return config
            try:
                self.cloudfront.update_distribution(Id=self.s["distribution"], IfMatch=got["ETag"], DistributionConfig=config)
                return config
            except (self.cloudfront.exceptions.PreconditionFailed, self.cloudfront.exceptions.InvalidIfMatchVersion):
                self.sleep(2 * (n + 1))
        raise Problem("The distribution kept changing while this ran. Nothing was overwritten. Try again in a few minutes.")

    def connect(self, key, attach):
        def edit(config):
            changed = set_key(config, key)
            if attach and not config.get("WebACLId"):
                config["WebACLId"] = self.s["web_acl"]
                changed = True
            return changed

        return self.change(edit).get("WebACLId") or ""

    def install(self, attach):
        self.check_it_is_the_installs()
        key = self.read("key")
        if not key:
            key = secrets.token_hex(32)
            self.write("key", key, "SecureString")
        attached = self.connect(key, attach)
        self.write("api-distributions", self.s["distribution"])
        self.write("mode", self.s["mode"])
        ours = attached == self.s["web_acl"]
        if attach or ours:
            self.write("firewall", "attached" if ours else "other")
        if ours:
            return "attached"
        return "not attached: the distribution has a web ACL of your own, and it was left as it is" if attached else "not attached"

    def hourly(self):
        """The key goes back on if an update took it off. The web ACL is only watched."""
        key = self.read("key")
        if not key:
            return "not set up"
        attached = self.connect(key, attach=False)
        ours = attached == self.s["web_acl"]
        if ours:
            if self.read("firewall") != "attached":
                self.write("firewall", "attached")
            return "attached"
        if self.read("firewall") == "attached":
            self.sns.publish(
                TopicArn=self.s["topic"],
                Subject="CoderHelm: the firewall is no longer attached",
                Message=(
                    f"The CoderHelm firewall was taken off the CloudFront distribution {self.s['distribution']} ({self.s['prefix']}). "
                    + ("Another web ACL is attached now." if attached else "No web ACL is attached now.")
                    + "\n\nIf someone did this on purpose, there is nothing to do: it won't be put back."
                    + "\nIf not, update the add-on's CloudFormation stack and change its Attach setting to any new value."
                ),
            )
            self.write("firewall", "other" if attached else "none")
        return "not attached"

    def remove(self):
        # The gateway first: with no mode it asks nothing of any request.
        for name in ("mode", "api-distributions"):
            self.forget(name)

        def edit(config):
            changed = set_key(config, None)
            if config.get("WebACLId") == self.s["web_acl"]:
                config["WebACLId"] = ""
                changed = True
            return changed

        try:
            self.change(edit)
        except self.cloudfront.exceptions.NoSuchDistribution:
            pass
        else:
            # The web ACL can be deleted once no edge uses it.
            for _ in range(40):
                if self.cloudfront.get_distribution(Id=self.s["distribution"])["Distribution"]["Status"] == "Deployed":
                    break
                self.sleep(15)
        for name in ("key", "firewall"):
            self.forget(name)


def set_key(config, key):
    """Our header on each origin that is the install's API, everyone else's headers untouched. True if that changed anything."""
    changed = False
    for origin in config["Origins"]["Items"]:
        if ".execute-api." not in origin.get("DomainName", ""):
            continue
        before = (origin.get("CustomHeaders") or {}).get("Items") or []
        after = [h for h in before if h["HeaderName"].lower() != HEADER]
        if key:
            after.append({"HeaderName": HEADER, "HeaderValue": key})
        if sorted(before, key=str) != sorted(after, key=str):
            origin["CustomHeaders"] = {"Quantity": len(after), **({"Items": after} if after else {})}
            changed = True
    return changed


def asked_to_attach(event):
    if event["RequestType"] == "Create":
        return True
    new, old = event["ResourceProperties"], event.get("OldResourceProperties") or {}
    return event["RequestType"] == "Update" and new.get("Attach") != old.get("Attach")


def answer(event, status, reason, data):
    body = {
        "Status": status,
        "Reason": reason,
        "PhysicalResourceId": event.get("PhysicalResourceId") or "firewall-connection",
        "StackId": event["StackId"],
        "RequestId": event["RequestId"],
        "LogicalResourceId": event["LogicalResourceId"],
        "Data": data,
    }
    req = urllib.request.Request(event["ResponseURL"], data=json.dumps(body).encode(), method="PUT", headers={"content-type": ""})
    urllib.request.urlopen(req, timeout=20).read()


def run(event, addon):
    """(status, reason, data) for CloudFormation."""
    try:
        if event["RequestType"] == "Delete":
            addon.remove()
            return "SUCCESS", "", {}
        return "SUCCESS", "", {"Firewall": addon.install(asked_to_attach(event))}
    except Problem as e:
        return "FAILED", str(e), {}
    except Exception as e:  # CloudFormation waits an hour for an answer that never comes
        print(json.dumps({"firewall_addon": "failed", "error": type(e).__name__}))
        return "FAILED", f"{type(e).__name__}: see this function's log", {}


def handler(event, _context):
    import boto3
    s = settings()
    addon = Addon(s, boto3.client("cloudfront"), boto3.client("ssm", region_name=s["region"]), boto3.client("sns"))
    if "RequestType" in event:
        return answer(event, *run(event, addon))
    return {"firewall": addon.hourly()}
