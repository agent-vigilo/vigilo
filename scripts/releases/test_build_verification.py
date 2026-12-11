"""Exercise release Build evidence with the GitHub API response shapes."""

from unittest import TestCase
from unittest.mock import Mock, call

from build_verification import find_verified_build


REPO = "agent-vigilo/vigilo"
RELEASE = "a" * 40
PR_HEAD = "b" * 40


def build(head=RELEASE, event="workflow_dispatch", **changes):
    return {"id": 1, "head_sha": head, "event": event, "status": "completed",
            "conclusion": "success"} | changes


def aggregate(checkout=RELEASE, outcome="success", step_outcome="success"):
    return {"name": "All Systems Go", "conclusion": outcome, "steps": [
        {"name": f"Verify Build checkout {checkout}", "conclusion": step_outcome},
    ]}


class BuildVerificationTests(TestCase):
    def test_reuses_successful_direct_build_on_the_tagged_commit(self):
        for event in ["push", "workflow_dispatch"]:
            with self.subTest(event=event):
                request = Mock(side_effect=[[], {"workflow_runs": [build(event=event)]},
                                            {"jobs": [aggregate()]}])
                self.assertEqual(find_verified_build(REPO, RELEASE, request), 1)

    def test_pr_head_sha_does_not_prove_the_test_checkout(self):
        request = Mock(side_effect=[[], {"workflow_runs": [build(event="pull_request")]},
                                    {"jobs": [aggregate(checkout=PR_HEAD)]}])
        self.assertIsNone(find_verified_build(REPO, RELEASE, request))

    def test_reuses_pr_build_if_its_checkout_is_the_tagged_commit(self):
        pull = {"merged_at": "2026-12-11T00:00:00Z", "merge_commit_sha": RELEASE,
                "head": {"sha": PR_HEAD}, "base": {"ref": "main"}}
        request = Mock(side_effect=[[pull], {"workflow_runs": []},
                                    {"workflow_runs": [build(PR_HEAD, "pull_request")]},
                                    {"jobs": [aggregate()]}])
        self.assertEqual(find_verified_build(REPO, RELEASE, request), 1)
        self.assertIn(call(f"repos/{REPO}/actions/workflows/build.yaml/runs",
                           head_sha=PR_HEAD, status="success", per_page=20), request.call_args_list)

    def test_fails_closed_for_failed_skipped_or_unverified_builds(self):
        for job in [aggregate(outcome="skipped"), aggregate(step_outcome="failure"),
                    {"name": "All Systems Go", "conclusion": "success", "steps": []}]:
            with self.subTest(job=job):
                request = Mock(side_effect=[[], {"workflow_runs": [build(event="pull_request")]},
                                            {"jobs": [job]}])
                self.assertIsNone(find_verified_build(REPO, RELEASE, request))

        for run in [build(conclusion="failure"), build(status="in_progress"), build(PR_HEAD)]:
            with self.subTest(run=run):
                request = Mock(side_effect=[[], {"workflow_runs": [run]}])
                self.assertIsNone(find_verified_build(REPO, RELEASE, request))
