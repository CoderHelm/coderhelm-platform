"""Permission changes compared as what they allow. A release's policies are
read as grants (who, action, resource, condition), every policy of a stack
together, against the running release's: only a grant no running one covers
holds an update for a person, and the hold names it. A statement moved to
another policy of the same role, a list in another order, a log group's ARN
written with or without ":*", an added condition or a dropped action apply
by themselves.

Run: python3 -m unittest discover -s lambda/tests
"""

import copy
import json
import unittest

import test_updater_native as base
import test_updater_real_permissions as rp

u = base.u
VALUES = {"Stage": "prod", "AWS::Partition": "aws", "AWS::Region": "us-east-1", "AWS::AccountId": "111122223333"}
ROLE = {"Type": "AWS::IAM::Role", "Properties": {"AssumeRolePolicyDocument": {"Statement": [
    {"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}}}
LOGS = {"Type": "AWS::Logs::LogGroup", "Properties": {"RetentionInDays": 30}}
QUEUE = {"Type": "AWS::SQS::Queue", "Properties": {}}
RULE = {"Type": "AWS::Events::Rule", "Properties": {"ScheduleExpression": "rate(1 hour)"}}
READ_LOGS = ["logs:FilterLogEvents", "logs:GetLogEvents", "logs:DescribeLogStreams"]


def statement(actions, resource, **kw):
    return dict({"Effect": "Allow", "Action": actions, "Resource": resource}, **kw)


def policy(kind, statements, name="WorkerRoleDefaultPolicy1A2B3C4D"):
    props = {"Roles": [{"Ref": "WorkerRole"}], "PolicyDocument": {"Version": "2012-10-17", "Statement": statements}}
    props["PolicyName" if kind == "AWS::IAM::Policy" else "Description"] = name
    return {"Type": kind, "Properties": props}


TABLE = statement(["dynamodb:GetItem", "dynamodb:Query"], {"Fn::Sub": "arn:${AWS::Partition}:dynamodb:${AWS::Region}:${AWS::AccountId}:table/${Stage}-jobs"})
READ = statement(READ_LOGS, {"Fn::GetAtt": ["BuildLogGroupF00DBA11", "Arn"]})


def send_from(rule):
    return {"Effect": "Allow", "Principal": {"Service": "events.amazonaws.com"},
            "Action": ["sqs:SendMessage", "sqs:GetQueueAttributes", "sqs:GetQueueUrl"],
            "Resource": {"Fn::GetAtt": ["JobQueue5E6F7A8B", "Arn"]},
            "Condition": {"ArnEquals": {"aws:SourceArn": {"Fn::GetAtt": [rule, "Arn"]}}}}


def queue_policy(*rules):
    return {"Type": "AWS::SQS::QueuePolicy", "Properties": {
        "Queues": [{"Ref": "JobQueue5E6F7A8B"}],
        "PolicyDocument": {"Version": "2012-10-17", "Statement": [send_from(r) for r in rules]}}}


def stack(**resources):
    base_res = {"WorkerRole": ROLE, "BuildLogGroupF00DBA11": LOGS, "JobQueue5E6F7A8B": QUEUE,
                "NightlySweepSchedule1A2B3C4D": RULE, "MonthTurnScheduleA1B2C3D4": RULE,
                "Default": policy("AWS::IAM::Policy", [TABLE, READ]),
                "JobQueuePolicy9C8D7E6F": queue_policy("NightlySweepSchedule1A2B3C4D")}
    base_res.update(resources)
    return {"Parameters": {"Stage": {"Type": "String"}}, "Resources": {k: v for k, v in base_res.items() if v is not None}}


def side(t):
    return {"t": t, "values": dict(VALUES), "replaced": set(), "scope": "Worker"}


def compare(new, old=None, changed=None):
    old = old or stack()
    if changed is None:
        changed = {lid: "Modify" for lid in set(old["Resources"]) | set(new["Resources"])
                   if json.dumps(old["Resources"].get(lid), sort_keys=True) != json.dumps(new["Resources"].get(lid), sort_keys=True)}
        for lid in changed:
            if lid not in old["Resources"]:
                changed[lid] = "Add"
            elif lid not in new["Resources"]:
                changed[lid] = "Remove"
    return u.grant_difference(side(old), side(new), changed)


class Widening(unittest.TestCase):
    """Held: the hold says what becomes newly allowed, and for whom."""

    def test_an_added_action_holds_and_is_named(self):
        new = stack(Default=policy("AWS::IAM::Policy", [statement(TABLE["Action"] + ["dynamodb:DeleteItem"], TABLE["Resource"]), READ]))
        widened, unknown = compare(new)
        self.assertEqual(unknown, {})
        self.assertEqual(widened, {"Default": ["newly allows dynamodb:DeleteItem on "
                                               "arn:aws:dynamodb:us-east-1:111122223333:table/prod-jobs for WorkerRole"]})

    def test_a_new_resource_arn_holds(self):
        other = "arn:aws:dynamodb:us-east-1:111122223333:table/prod-billing"
        new = stack(Default=policy("AWS::IAM::Policy", [statement(TABLE["Action"], [TABLE["Resource"], other]), READ]))
        widened, _ = compare(new)
        self.assertEqual(widened, {"Default": [f"newly allows dynamodb:GetItem, dynamodb:Query on {other} for WorkerRole"]})

    def test_a_wildcard_holds(self):
        new = stack(Default=policy("AWS::IAM::Policy", [TABLE, statement(READ_LOGS, "*")]))
        widened, _ = compare(new)
        self.assertIn("newly allows logs:DescribeLogStreams, logs:FilterLogEvents, logs:GetLogEvents on * for WorkerRole",
                      widened["Default"])

    def test_a_new_sender_to_a_queue_holds_and_says_which(self):
        new = stack(JobQueuePolicy9C8D7E6F=queue_policy("NightlySweepSchedule1A2B3C4D", "MonthTurnScheduleA1B2C3D4"))
        widened, _ = compare(new)
        self.assertEqual(widened, {"JobQueuePolicy9C8D7E6F": [
            "newly allows sqs:GetQueueAttributes, sqs:GetQueueUrl, sqs:SendMessage on JobQueue for the AWS service "
            "events.amazonaws.com when aws:SourceArn is MonthTurnSchedule"]})

    def test_a_key_policy_opened_to_anyone_holds(self):
        def key(principal, action):
            return {"Type": "AWS::KMS::Key", "Properties": {"KeyPolicy": {"Statement": [
                {"Effect": "Allow", "Principal": {"AWS": principal}, "Action": action, "Resource": "*"}]}}}
        widened, _ = compare(stack(Key=key("*", "kms:Decrypt")), stack(Key=key("arn:aws:iam::111122223333:root", "kms:*")))
        self.assertEqual(widened, {"Key": ["newly allows kms:Decrypt on * for anyone"]})
        # A policy written as text it can't read counts whenever it differs.
        widened, _ = compare(stack(Key={"Type": "AWS::KMS::Key", "Properties": {"KeyPolicy": "b"}}),
                             stack(Key={"Type": "AWS::KMS::Key", "Properties": {"KeyPolicy": "a"}}))
        self.assertEqual(list(widened), ["Key"])

    def test_a_dropped_deny_holds(self):
        deny = {"Effect": "Deny", "Action": "dynamodb:DeleteTable", "Resource": "*"}
        old = stack(Default=policy("AWS::IAM::Policy", [TABLE, READ, deny]))
        widened, _ = compare(stack(), old)
        self.assertEqual(widened, {"Default": ["no longer denies dynamodb:DeleteTable on * for WorkerRole"]})

    def test_a_dropped_boundary_holds(self):
        bounded = copy.deepcopy(ROLE)
        bounded["Properties"]["PermissionsBoundary"] = "arn:aws:iam::111122223333:policy/example-boundary"
        widened, _ = compare(stack(), stack(WorkerRole=bounded))
        self.assertEqual(widened, {"WorkerRole": [
            "drops the permissions boundary arn:aws:iam::111122223333:policy/example-boundary for WorkerRole"]})

    def test_a_not_action_statement_counts_whenever_it_differs(self):
        st = {"Effect": "Allow", "NotAction": "iam:*", "Resource": "*"}
        widened, _ = compare(stack(Default=policy("AWS::IAM::Policy", [TABLE, READ, st])))
        self.assertIn("Default", widened)
        self.assertIn("NotAction", widened["Default"][0])

    def test_what_cant_be_resolved_counts(self):
        new = stack(Default=policy("AWS::IAM::Policy", [statement(TABLE["Action"], {"Fn::ImportValue": "elsewhere"}), READ]))
        widened, unknown = compare(new)
        self.assertEqual(widened, {})
        self.assertIn("Default", unknown)


class Wildcards(unittest.TestCase):
    """A wildcard in the new grant is covered only by a running pattern at
    least as broad: a `?` never covers a `*`, and a `*` covers both."""

    def test_patterns(self):
        cases = [
            ("s3:Get?", "s3:Get*", False), ("s3:Get?", "s3:GetX", True), ("s3:Get?", "s3:Get?", True),
            ("s3:Get*", "s3:Get?", True), ("s3:*", "s3:Get*", True), ("s3:Get*", "s3:*", False),
            ("arn:aws:s3:::b/?", "arn:aws:s3:::b/*", False), ("arn:aws:s3:::b/*", "arn:aws:s3:::b/a/*", True),
            ("arn:aws:s3:::b/*/x", "arn:aws:s3:::b/*", False), ("arn:aws:s3:::b/a?*", "arn:aws:s3:::b/a*", False),
            ("arn:aws:s3:::b/a*?", "arn:aws:s3:::b/ab?", True), ("arn:aws:s3:::b/??", "arn:aws:s3:::b/?*", False),
            ("*", "anything*?", True),
        ]
        for wide, narrow, want in cases:
            self.assertEqual(u._pattern_covers(wide, narrow, False), want, (wide, narrow))
        # Actions compare without case, resources with it.
        self.assertTrue(u._pattern_covers("S3:GET*", "s3:getobject", True))
        self.assertFalse(u._pattern_covers("arn:aws:s3:::B/*", "arn:aws:s3:::b/x", False))

    def test_a_question_mark_running_never_covers_a_new_star(self):
        old = stack(Default=policy("AWS::IAM::Policy", [TABLE, statement("logs:Get?", "arn:aws:s3:::reports/?")]))
        for action, resource in (("logs:Get*", "arn:aws:s3:::reports/?"), ("logs:Get?", "arn:aws:s3:::reports/*"),
                                 ("logs:Get*", "arn:aws:s3:::reports/*")):
            widened, _ = compare(stack(Default=policy("AWS::IAM::Policy", [TABLE, statement(action, resource)])), old)
            self.assertIn("Default", widened, (action, resource))
        # The other way round narrows: a star running covers a question mark new.
        star = stack(Default=policy("AWS::IAM::Policy", [TABLE, statement("logs:Get*", "arn:aws:s3:::reports/*")]))
        self.assertEqual(compare(old, star), ({}, {}))

    def test_the_release_notes_compare_the_same_way(self):
        import importlib.util
        import pathlib
        import tempfile
        path = pathlib.Path(__file__).resolve().parents[2] / ".github" / "scripts" / "iam_diff.py"
        spec = importlib.util.spec_from_file_location("iam_diff_wildcards", path)
        iam_diff = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(iam_diff)
        root = pathlib.Path(tempfile.mkdtemp())
        for name, t in (("old", stack(Default=policy("AWS::IAM::Policy", [TABLE, statement("logs:Get?", "*")]))),
                        ("new", stack(Default=policy("AWS::IAM::Policy", [TABLE, statement("logs:Get*", "*")]))),
                        ("narrow", stack(Default=policy("AWS::IAM::Policy", [TABLE, statement("logs:GetX", "*")])))):
            (root / name / "stacks").mkdir(parents=True)
            (root / name / "stacks" / "Worker.json").write_text(json.dumps(t))
            (root / name / "coderhelm.json").write_text(json.dumps({"Resources": {}}))
        (change,) = iam_diff.diff(root / "old", root / "new")
        self.assertEqual(change[1], "Default")
        self.assertIn("newly allows logs:Get*", change[3])
        self.assertEqual(iam_diff.diff(root / "old", root / "narrow"), [])


class Narrowing(unittest.TestCase):
    """Applied by itself: nothing becomes newly allowed."""

    def assertNothingNew(self, new, old=None):
        self.assertEqual(compare(new, old), ({}, {}))

    def test_a_dropped_action_or_resource(self):
        self.assertNothingNew(stack(Default=policy("AWS::IAM::Policy", [statement("dynamodb:GetItem", TABLE["Resource"]), READ])))
        self.assertNothingNew(stack(Default=policy("AWS::IAM::Policy", [TABLE])))
        self.assertNothingNew(stack(JobQueuePolicy9C8D7E6F=queue_policy()),
                              stack(JobQueuePolicy9C8D7E6F=queue_policy("NightlySweepSchedule1A2B3C4D", "MonthTurnScheduleA1B2C3D4")))

    def test_an_added_condition_or_fewer_condition_values(self):
        cond = {"StringEquals": {"aws:RequestedRegion": ["us-east-1", "us-west-2"]}}
        narrower = {"StringEquals": {"aws:RequestedRegion": "us-east-1"}, "Bool": {"aws:SecureTransport": "true"}}
        old = stack(Default=policy("AWS::IAM::Policy", [dict(TABLE, Condition=cond), READ]))
        self.assertNothingNew(stack(Default=policy("AWS::IAM::Policy", [dict(TABLE, Condition=narrower), READ])), old)
        self.assertNothingNew(stack(Default=policy("AWS::IAM::Policy", [dict(TABLE, Condition=cond), READ])))
        # The other way round widens: a condition dropped, or a value added.
        widened, _ = compare(stack(), old)
        self.assertIn("Default", widened)

    def test_a_wildcard_narrowed_to_one_resource(self):
        old = stack(Default=policy("AWS::IAM::Policy", [TABLE, statement(READ_LOGS, "*")]))
        self.assertNothingNew(stack(), old)

    def test_a_negated_condition_with_more_values(self):
        no = {"StringNotEquals": {"aws:PrincipalTag/team": ["a"]}}
        more = {"StringNotEquals": {"aws:PrincipalTag/team": ["a", "b"]}}
        old = stack(Default=policy("AWS::IAM::Policy", [dict(TABLE, Condition=no), READ]))
        self.assertNothingNew(stack(Default=policy("AWS::IAM::Policy", [dict(TABLE, Condition=more), READ])), old)
        widened, _ = compare(old, stack(Default=policy("AWS::IAM::Policy", [dict(TABLE, Condition=more), READ])))
        self.assertIn("Default", widened)


class Equivalent(unittest.TestCase):
    """Applied by itself: the same grants, written another way."""

    def assertNothingNew(self, new, old=None):
        self.assertEqual(compare(new, old), ({}, {}))

    def test_reordered_statements_actions_and_resources(self):
        swapped = statement(list(reversed(TABLE["Action"])), [TABLE["Resource"]])
        self.assertNothingNew(stack(Default=policy("AWS::IAM::Policy", [READ, swapped])))

    def test_a_statement_moved_to_an_overflow_policy_of_the_same_role(self):
        # CDK splits a large role policy into managed "overflow" policies and
        # may move a statement between them from one release to the next.
        old = stack(Default=policy("AWS::IAM::Policy", [TABLE]),
                    Overflow1=policy("AWS::IAM::ManagedPolicy", [READ], "WorkerRoleOverflowPolicy1"))
        new = stack(Default=policy("AWS::IAM::Policy", [TABLE, READ]),
                    Overflow1=policy("AWS::IAM::ManagedPolicy", [statement("logs:GetLogEvents", READ["Resource"])], "WorkerRoleOverflowPolicy1"))
        self.assertNothingNew(new, old)
        # The same grants spread over a new overflow policy.
        split = stack(Default=policy("AWS::IAM::Policy", [TABLE]),
                      Overflow2=policy("AWS::IAM::ManagedPolicy", [READ], "WorkerRoleOverflowPolicy2"))
        self.assertNothingNew(split)

    def test_moved_to_another_role_is_new_for_that_role(self):
        other = dict(ROLE)
        moved = policy("AWS::IAM::Policy", [READ], "OtherRolePolicy")
        moved["Properties"]["Roles"] = [{"Ref": "OtherRole"}]
        widened, _ = compare(stack(Default=policy("AWS::IAM::Policy", [TABLE]), OtherRole=other, Moved=moved))
        self.assertIn("for OtherRole", " ".join(widened["Moved"]))

    def test_a_log_group_written_with_and_without_the_star(self):
        # aws-cdk-lib grants a log group's reads on its bare ARN and on its Arn (":*").
        bare = {"Fn::Join": ["", ["arn:", {"Ref": "AWS::Partition"}, {"Fn::Sub": ":logs:${AWS::Region}:"}, {"Ref": "AWS::AccountId"},
                                  ":log-group:", {"Ref": "BuildLogGroupF00DBA11"}]]}
        new = stack(Default=policy("AWS::IAM::Policy", [TABLE, statement(READ_LOGS, [bare, READ["Resource"]])]))
        self.assertNothingNew(new)
        # The star the other way (a log group's streams) is new.
        old = stack(Default=policy("AWS::IAM::Policy", [TABLE, statement(READ_LOGS, bare)]))
        widened, _ = compare(stack(), old)
        self.assertIn("BuildLogGroup:*", " ".join(widened["Default"]))

    def test_a_role_attaching_its_own_managed_policy_by_arn(self):
        mp = policy("AWS::IAM::ManagedPolicy", [READ], "Reads")
        mp["Properties"].pop("Roles")
        role = copy.deepcopy(ROLE)
        role["Properties"]["ManagedPolicyArns"] = [{"Ref": "Reads"}]
        old = stack(Default=policy("AWS::IAM::Policy", [TABLE, READ]))
        self.assertNothingNew(stack(Default=policy("AWS::IAM::Policy", [TABLE]), Reads=mp, WorkerRole=role), old)

    def test_a_description_or_tag_is_no_permission(self):
        role = copy.deepcopy(ROLE)
        role["Properties"].update(Description="the worker", Tags=[{"Key": "a", "Value": "b"}])
        self.assertNothingNew(stack(WorkerRole=role))


class InTheUpdate(unittest.TestCase):
    """Through permission_changes and the hourly window: a release that
    only moves or narrows grants applies; one that widens waits, naming what."""

    def setUp(self):
        self.case = rp.ScheduledUpdates("test_the_same_policies_apply_by_themselves")
        self.case.setUp()
        self.addCleanup(self.case.tearDown)

    def policy_change(self, new_policy):
        return rp.Templates(new_policy=new_policy)

    def test_a_narrowed_policy_applies_by_itself(self):
        p = copy.deepcopy(rp.POLICY)
        p["Properties"]["PolicyDocument"]["Statement"][0]["Action"] = ["dynamodb:GetItem"]
        p["Properties"]["PolicyDocument"]["Statement"][1]["Condition"] = {"Bool": {"aws:SecureTransport": "true"}}
        cfn = self.policy_change(p)
        self.assertEqual(self.case.run_scheduled(cfn)["native"], "executing")
        self.assertEqual(self.case.entry()["permission_changes"], [])

    def test_a_widened_policy_waits_and_the_hold_names_it(self):
        p = copy.deepcopy(rp.POLICY)
        p["Properties"]["PolicyDocument"]["Statement"].append({"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::example-reports/*"})
        cfn = self.policy_change(p)
        self.assertEqual(self.case.run_scheduled(cfn)["native"], "review")
        self.assertEqual(cfn.executed, [])
        hold = u.native_hold(self.case.store, self.case.env, self.case.entry())
        self.assertIn("auto-update held: it changes permissions", hold)
        self.assertIn("newly allows s3:GetObject on arn:aws:s3:::example-reports/* for WorkerRole", hold)


if __name__ == "__main__":
    unittest.main()
