"""The self-hosted firewall add-on against a fake CloudFront: whatever happens
around it, it never replaces a web ACL, never brings one back that someone
took off, and never writes over a change made meanwhile.

Run: python3 -m unittest discover -s lambda/tests
"""
import copy
import importlib.util
import itertools
import pathlib
import unittest

SPEC = importlib.util.spec_from_file_location("firewall_addon", pathlib.Path(__file__).resolve().parents[1] / "firewall-addon" / "handler.py")
addon = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(addon)

OURS = "arn:aws:wafv2:us-east-1:111122223333:global/webacl/coderhelm-prod-firewall/a"
THEIRS = "arn:aws:wafv2:us-east-1:111122223333:global/webacl/fernway/b"
S = {"prefix": "coderhelm-prod", "region": "eu-west-1", "distribution": "E123456789", "web_acl": OURS, "mode": "observe", "topic": "t"}


class Missing(Exception):
    pass


class Stale(Exception):
    pass


class InvalidIfMatch(Exception):
    pass


class Gone(Exception):
    pass


class CloudFront:
    class exceptions:
        PreconditionFailed = Stale
        InvalidIfMatchVersion = InvalidIfMatch
        NoSuchDistribution = Gone

    def __init__(self, acl="", tag="coderhelm-prod"):
        self.config = {
            "WebACLId": acl,
            "Comment": "kept",
            "Origins": {"Quantity": 3, "Items": [
                {"Id": "api", "DomainName": "abc.execute-api.eu-west-1.amazonaws.com", "CustomHeaders": {"Quantity": 1, "Items": [{"HeaderName": "x-theirs", "HeaderValue": "1"}]}},
                {"Id": "s3", "DomainName": "site.s3.eu-west-1.amazonaws.com", "CustomHeaders": {"Quantity": 0}},
                {"Id": "stream", "DomainName": "abc.lambda-url.eu-west-1.on.aws", "CustomHeaders": {"Quantity": 0}},
            ]},
        }
        self.tag, self.etag, self.writes, self.between = tag, 1, [], []

    def get_distribution(self, Id):
        return {"Distribution": {"ARN": "arn", "Status": "Deployed"}}

    def list_tags_for_resource(self, Resource):
        return {"Tags": {"Items": [{"Key": "coderhelm:install", "Value": self.tag}]}}

    def get_distribution_config(self, Id):
        return {"ETag": str(self.etag), "DistributionConfig": copy.deepcopy(self.config)}

    def update_distribution(self, Id, IfMatch, DistributionConfig):
        if self.between:
            self.person(self.between.pop(0))
        if IfMatch != str(self.etag):
            raise Stale()
        self.writes.append(DistributionConfig.get("WebACLId"))
        self.config = copy.deepcopy(DistributionConfig)
        self.etag += 1

    # What others do to it.

    def person(self, acl):
        self.config["WebACLId"] = acl
        self.etag += 1

    def stack_update(self, keeps_acl):
        """An install's update or rollback: the header goes, and AWS doesn't say whether the web ACL stays."""
        self.config["Origins"]["Items"][0]["CustomHeaders"] = {"Quantity": 0}
        if not keeps_acl:
            self.config["WebACLId"] = ""
        self.etag += 1

    def key(self, n=0):
        items = self.config["Origins"]["Items"][n]["CustomHeaders"].get("Items") or []
        return next((h["HeaderValue"] for h in items if h["HeaderName"] == addon.HEADER), None)


class Ssm:
    class exceptions:
        ParameterNotFound = Missing

    def __init__(self):
        self.p = {}

    def get_parameter(self, Name, WithDecryption):
        if Name not in self.p:
            raise Missing()
        return {"Parameter": {"Value": self.p[Name]}}

    def put_parameter(self, Name, Value, Type, Overwrite):
        self.p[Name] = Value

    def delete_parameter(self, Name):
        if self.p.pop(Name, None) is None:
            raise Missing()


class Sns:
    def __init__(self):
        self.sent = []

    def publish(self, **m):
        self.sent.append(m)


def make(acl="", tag="coderhelm-prod"):
    cf = CloudFront(acl, tag)
    return addon.Addon(S, cf, Ssm(), Sns(), sleep=lambda _: None), cf


CREATE = {"RequestType": "Create", "ResourceProperties": {"Attach": "1"}}
UPDATE = {"RequestType": "Update", "ResourceProperties": {"Attach": "1", "OriginLock": "enforce"}, "OldResourceProperties": {"Attach": "1"}}
AGAIN = {"RequestType": "Update", "ResourceProperties": {"Attach": "2"}, "OldResourceProperties": {"Attach": "1"}}
DELETE = {"RequestType": "Delete", "ResourceProperties": {"Attach": "1"}}


class Addon(unittest.TestCase):
    def test_it_attaches_when_nothing_is_attached_and_keeps_everything_else(self):
        a, cf = make()
        self.assertEqual(addon.run(CREATE, a), ("SUCCESS", "", {"Firewall": "attached"}))
        self.assertEqual(cf.config["WebACLId"], OURS)
        self.assertEqual(len(cf.key()), 64)
        self.assertEqual(cf.config["Origins"]["Items"][0]["CustomHeaders"]["Items"][0], {"HeaderName": "x-theirs", "HeaderValue": "1"})
        self.assertEqual((cf.key(1), cf.key(2), cf.config["Comment"]), (None, None, "kept"))
        self.assertEqual(a.read("mode"), "observe")
        self.assertEqual(a.read("api-distributions"), S["distribution"])

    def test_a_companys_own_web_acl_stays_through_everything(self):
        a, cf = make(THEIRS)
        status, _, data = addon.run(CREATE, a)
        self.assertEqual(status, "SUCCESS")
        self.assertIn("left as it is", data["Firewall"])
        for e in (UPDATE, AGAIN):
            addon.run(e, a)
        a.hourly()
        addon.run(DELETE, a)
        self.assertEqual(cf.config["WebACLId"], THEIRS)
        self.assertEqual(set(cf.writes), {THEIRS}, "every write sent back the one attached")
        self.assertEqual(a.sns.sent, [])

    def test_one_attached_between_the_read_and_the_write_stays(self):
        a, cf = make()
        cf.between = [THEIRS]
        addon.run(CREATE, a)
        self.assertEqual(cf.config["WebACLId"], THEIRS)

    def test_one_taken_off_between_the_read_and_the_write_stays_off(self):
        a, cf = make(THEIRS)
        cf.between = [""]
        a.write("key", "k")
        a.hourly()
        self.assertEqual(cf.config["WebACLId"], "")
        self.assertEqual(cf.key(), "k")

    def test_a_web_acl_someone_took_off_never_comes_back_and_is_said_once(self):
        a, cf = make()
        addon.run(CREATE, a)
        cf.person("")
        for _ in range(3):
            a.hourly()
        addon.run(UPDATE, a)
        a.hourly()
        self.assertEqual(cf.config["WebACLId"], "")
        self.assertEqual(len(a.sns.sent), 1)
        self.assertNotIn(cf.key(), str(a.sns.sent))
        # Only the admin's own request attaches it again.
        self.assertEqual(addon.run(AGAIN, a)[2], {"Firewall": "attached"})

    def test_an_update_or_rollback_of_the_install_loses_only_the_key_which_goes_back(self):
        for keeps in (True, False):
            a, cf = make()
            addon.run(CREATE, a)
            key = cf.key()
            cf.stack_update(keeps_acl=keeps)
            a.hourly()
            self.assertEqual(cf.key(), key)
            self.assertEqual(cf.config["WebACLId"], OURS if keeps else "")
            self.assertEqual(len(a.sns.sent), 0 if keeps else 1, "said plainly when it is gone")

    def test_every_order_of_events_leaves_the_last_persons_choice(self):
        """Nothing the add-on does by itself changes which web ACL is attached."""
        def hourly(a, cf): a.hourly()
        def update(a, cf): addon.run(UPDATE, a)
        def stack(a, cf): cf.stack_update(keeps_acl=True)
        def off(a, cf): cf.person("")
        def theirs(a, cf): cf.person(THEIRS)
        for order in itertools.product((hourly, update, stack, off, theirs), repeat=4):
            a, cf = make()
            addon.run(CREATE, a)
            expected = OURS
            for step in order:
                step(a, cf)
                expected = {off: "", theirs: THEIRS}.get(step, expected)
                self.assertEqual(cf.config["WebACLId"], expected, [s.__name__ for s in order])

    def test_deleting_it_takes_off_ours_and_the_key(self):
        a, cf = make()
        addon.run(CREATE, a)
        self.assertEqual(addon.run(DELETE, a)[0], "SUCCESS")
        self.assertEqual((cf.config["WebACLId"], cf.key(), a.ssm.p), ("", None, {}))
        self.assertEqual(addon.run(DELETE, a)[0], "SUCCESS", "twice is fine")

    def test_another_distribution_is_never_touched(self):
        a, cf = make(tag="something-else")
        status, reason, _ = addon.run(CREATE, a)
        self.assertEqual(status, "FAILED")
        self.assertIn("isn't the CoderHelm install", reason)
        self.assertEqual((cf.writes, a.ssm.p), ([], {}))

    def test_a_distribution_that_keeps_changing_is_left_alone(self):
        a, cf = make()
        cf.between = [""] * addon.TRIES
        status, reason, _ = addon.run(CREATE, a)
        self.assertEqual((status, cf.writes), ("FAILED", []))
        self.assertIn("Nothing was overwritten", reason)

    def test_nothing_changed_means_nothing_written(self):
        a, cf = make()
        addon.run(CREATE, a)
        n = len(cf.writes)
        a.hourly()
        addon.run(UPDATE, a)
        self.assertEqual(len(cf.writes), n)


if __name__ == "__main__":
    unittest.main()
