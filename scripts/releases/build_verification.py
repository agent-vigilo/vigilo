"""Find a successful Build that verified the exact release commit."""

import argparse
import json
import subprocess


def github_api(path, **fields):
    command = ["gh", "api", "--method", "GET", path]
    for name, value in fields.items():
        command.extend(["-f", f"{name}={value}"])
    result = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, timeout=30)
    return json.loads(result.stdout)


def find_verified_build(repository, commit, request=github_api):
    """Return the successful Build's run ID, or None when the release needs CI."""
    repo = f"repos/{repository}"
    pulls = request(f"{repo}/commits/{commit}/pulls", per_page=30)
    heads = {commit: {"push", "workflow_dispatch", "pull_request"}}
    for pull in pulls:
        if (pull["merged_at"] and pull["merge_commit_sha"] == commit
                and pull["base"]["ref"] == "main"):
            heads.setdefault(pull["head"]["sha"], set()).add("pull_request")

    for head, events in heads.items():
        runs = request(f"{repo}/actions/workflows/build.yaml/runs",
                       head_sha=head, status="success", per_page=20)["workflow_runs"]
        for run in runs:
            event = run["event"]
            if (run["head_sha"] != head or event not in events or run["status"] != "completed"
                    or run["conclusion"] != "success"):
                continue
            jobs = request(f"{repo}/actions/runs/{run['id']}/jobs",
                           filter="all", per_page=100)["jobs"]
            for job in jobs:
                if job["name"] != "All Systems Go" or job["conclusion"] != "success":
                    continue
                # GitHub reports the PR head SHA in run metadata. The Build
                # step records the merge commit that the PR actually tested.
                if event != "pull_request" or any(
                    step["name"] == f"Verify Build checkout {commit}"
                    and step["conclusion"] == "success" for step in job["steps"]
                ):
                    return run["id"]
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository")
    parser.add_argument("commit")
    args = parser.parse_args()
    run = find_verified_build(args.repository, args.commit)
    if run is not None:
        print(run)


if __name__ == "__main__":
    main()
