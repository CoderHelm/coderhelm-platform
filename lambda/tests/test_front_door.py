"""The front door's key: made once, given to CloudFormation, never logged, and
"yes" only when every distribution is really sending it.

Run: python3 -m unittest discover -s lambda/tests
"""
import contextlib
import importlib.util
import io
import json
import os
import pathlib
import unittest

SPEC = importlib.util.spec_from_file_location("front_door", pathlib.Path(__file__).resolve().parents[1] / "front-door" / "handler.py")
door = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(door)


class Missing(Exception):
    pass


class Exists(Exception):
    pass


class Ssm:
    class exceptions:
        ParameterNotFound = Missing
        ParameterAlreadyExists = Exists

    def __init__(self, **p):
        self.p = {f"/coderhelm-prod/origin/{k.replace('_', '-')}": v for k, v in p.items()}
        self.race = None

    def get_parameter(self, Name, WithDecryption):
        if Name not in self.p:
            raise Missing()
        return {"Parameter": {"Value": self.p[Name]}}

    def put_parameter(self, Name, Value, **_):
        if self.race:
            self.p[Name] = self.race
        if Name in self.p:
            raise Exists()
        self.p[Name] = Value


def dist(key="k", status="Deployed", enabled=True, host="a.execute-api.us-east-1.amazonaws.com", name=door.HEADER):
    headers = {"Quantity": 1, "Items": [{"HeaderName": name, "HeaderValue": key}]} if key else {"Quantity": 0}
    return {"Status": status, "DistributionConfig": {"Enabled": enabled, "Origins": {"Items": [
        {"DomainName": host, "CustomHeaders": headers},
        {"DomainName": "pages.s3.us-east-1.amazonaws.com"},
    ]}}}


class CloudFront:
    def __init__(self, **d):
        self.d, self.asked = d, 0

    def get_distribution(self, Id):
        self.asked += 1
        return {"Distribution": self.d[Id]}


class FrontDoor(unittest.TestCase):
    def setUp(self):
        os.environ["ORIGIN_PARAMETERS"] = "/coderhelm-prod/origin/"
        door._answers.clear()

    def test_the_key_is_made_once_and_two_at_once_agree(self):
        ssm = Ssm()
        key = door.ensure_key(ssm)
        self.assertEqual(len(key), 64)
        self.assertEqual(door.ensure_key(ssm), key)
        ssm = Ssm()
        ssm.race = "first"
        self.assertEqual(door.ensure_key(ssm), "first")

    def test_yes_only_when_every_distribution_sends_it_now(self):
        for want, a, b in [
            (True, dist(), dist()),
            (True, dist(name="X-CoderHelm-Origin-Key"), dist()),
            (False, dist(), dist(key="old")),
            (False, dist(), dist(key="")),
            (False, dist(status="InProgress"), dist()),
            (False, dist(enabled=False), dist()),
            (False, dist(host="other.example.com"), dist()),
        ]:
            door._answers.clear()
            self.assertIs(door.carries("api", Ssm(key="k", api_distributions="E1,E2"), CloudFront(E1=a, E2=b)), want)
        door._answers.clear()
        self.assertFalse(door.carries("stream", Ssm(key="k", api_distributions="E1"), CloudFront(E1=dist())), "none named for the streams")

    def test_an_answer_is_shared_for_a_few_seconds_only(self):
        cf, ssm, clock = CloudFront(E1=dist()), Ssm(key="k", api_distributions="E1"), [0]
        for _ in range(5):
            self.assertTrue(door.carries("api", ssm, cf, now=lambda: clock[0]))
        self.assertEqual(cf.asked, 1)
        cf.d["E1"] = dist(key="")
        clock[0] = door.FRESH_SECONDS
        self.assertFalse(door.carries("api", ssm, cf, now=lambda: clock[0]))

    def test_cloudformation_always_gets_an_answer_and_the_log_never_gets_the_key(self):
        sent, out = [], io.StringIO()
        event = {"RequestType": "Create", "StackId": "s", "RequestId": "r", "LogicalResourceId": "l", "ResponseURL": "https://example.com"}

        class Broken(Ssm):
            def get_parameter(self, **_):
                raise RuntimeError("secret words")

        with contextlib.redirect_stdout(out):
            for ssm in (Ssm(key="the-key"), Broken()):
                door.custom_resource(event, ssm, lambda _url, data: sent.append(json.loads(data)))
            door.custom_resource({**event, "RequestType": "Delete", "PhysicalResourceId": "origin-key"}, Broken(), lambda _url, data: sent.append(json.loads(data)))
        self.assertEqual([s["Status"] for s in sent], ["SUCCESS", "FAILED", "SUCCESS"])
        self.assertTrue(all(s["NoEcho"] and s["PhysicalResourceId"] == "origin-key" for s in sent))
        self.assertEqual(sent[0]["Data"], {"Value": "the-key"})
        self.assertNotIn("the-key", out.getvalue())
        self.assertNotIn("secret words", out.getvalue() + sent[1]["Reason"])


if __name__ == "__main__":
    unittest.main()
