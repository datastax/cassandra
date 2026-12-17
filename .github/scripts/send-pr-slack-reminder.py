#!/usr/bin/env python3
"""
Daily PR Review Reminder Script
Fetches open PRs for the Query Team and posts a plain-text grouped digest to Slack.
"""

from __future__ import annotations

from collections import defaultdict
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

# Mapping of GitHub handles to display names
DISPLAY_NAMES = {
    "adelapena": "Andrés de la Peña",
    "ekaterinadimitrova2": "Ekaterina Dimitrova",
    "eolivelli": "Enrico Olivelli",
    "galarcel": "Mauricio Martinez",
    "jkni": "Joel Knighton",
    "k-rus": "Ruslan Fomkin",
    "pkolaczk": "Piotr Kołaczkowski",
    "weideng1": "Wei Deng",
    "blambov": "Branimir Lambov",
    "jeremiahdjordan": "Jeremiah Jordan",
    "markwolters": "Mark Wolters",
    "piyushk010": "Piyush",
    "tlwillke": "Ted Willke",
}

# Team configuration (GitHub logins in lowercase)
TEAM_MEMBERS = {
    "weideng1",
    "pkolaczk",
    "k-rus",
    "adelapena",
    "ekaterinadimitrova2",
    "galarcel",
}
TEAM_LABELS = {"query-team", "query-db-team"}


def get_display_name(login: str, name: str | None = None) -> str:
    """Return friendly display name for a GitHub user."""
    if not login:
        return "unknown"
    normalized = login.lower()
    if normalized in DISPLAY_NAMES:
        return DISPLAY_NAMES[normalized]
    if name and name.strip():
        return name.strip()
    return f"@{login}"


def fetch_open_prs(repo: str) -> list[dict]:
    """Fetch open, non-draft PRs using GitHub CLI."""
    fields = "number,title,url,author,reviewRequests,assignees,labels,isDraft"
    cmd = [
        "gh", "pr", "list",
        "--repo", repo,
        "--state", "open",
        "--limit", "100",
        "--json", fields,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    prs = json.loads(result.stdout)
    return [pr for pr in prs if not pr.get("isDraft", False)]


def is_query_team_pr(pr: dict) -> bool:
    """Check if PR is authored by, assigned to, requested from, or labeled for Query Team."""
    author = pr.get("author", {}).get("login", "").lower()
    if author in TEAM_MEMBERS:
        return True

    for req in pr.get("reviewRequests", []):
        reviewer = (req.get("slug") or req.get("name") or req.get("login") or "").lower()
        if reviewer in TEAM_MEMBERS or reviewer in TEAM_LABELS:
            return True

    for assignee in pr.get("assignees", []):
        login = assignee.get("login", "").lower()
        if login in TEAM_MEMBERS or login in TEAM_LABELS:
            return True

    for label in pr.get("labels", []):
        name = label.get("name", "").lower()
        if name in TEAM_LABELS:
            return True

    return False


def build_slack_message(repo: str, prs: list[dict]) -> str:
    """Build a plain-text digest grouped by requested reviewer."""
    if not prs:
        return f"🎉 No pending PRs for Query Team in {repo}!"

    # Group PRs by reviewer (only include query team reviewers)
    grouped: dict[str, list[dict]] = defaultdict(list)
    no_reviewer_key = "(No reviewer requested)"

    for pr in prs:
        team_reviewers = []
        for req in pr.get("reviewRequests", []):
            login = req.get("login") or req.get("name") or req.get("slug") or ""
            if login.lower() in TEAM_MEMBERS or login.lower() in TEAM_LABELS:
                display = get_display_name(login, req.get("name"))
                team_reviewers.append(display)

        if team_reviewers:
            for reviewer_display in team_reviewers:
                grouped[reviewer_display].append(pr)
        else:
            grouped[no_reviewer_key].append(pr)

    sorted_reviewers = sorted(
        grouped.keys(),
        key=lambda r: ("zzzz" if r == no_reviewer_key else r.lower()),
    )

    lines = [f"📬 Pending PRs for Query Team ({len(prs)}) in {repo}:"]

    for reviewer in sorted_reviewers:
        reviewer_prs = grouped[reviewer]
        seen_numbers = set()
        unique_prs = []
        for pr in reviewer_prs:
            if pr["number"] not in seen_numbers:
                seen_numbers.add(pr["number"])
                unique_prs.append(pr)

        lines.append(f"\n{reviewer} ({len(unique_prs)}):")
        for pr in unique_prs:
            num = pr["number"]
            title = pr["title"]
            author_info = pr.get("author", {})
            author_login = author_info.get("login", "")
            author_name = author_info.get("name", "")
            author_display = get_display_name(author_login, author_name)
            url = pr["url"]
            lines.append(f"• #{num} {title} (by {author_display}) - {url}")

    return "\n".join(lines)


def send_to_slack(webhook_url: str, message: str) -> None:
    """Send JSON payload with message to Slack Webhook."""
    payload = json.dumps({
        "message": message,
        "text": message,
        "body": message,
    }).encode("utf-8")

    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
    )

    try:
        with urllib.request.urlopen(req) as response:
            status = response.getcode()
            body = response.read().decode("utf-8")
            print(f"Slack Response: {body}")
            print(f"HTTP Status: {status}")
            if 200 <= status < 300:
                print("Successfully posted reminder to Slack.")
            else:
                sys.exit(f"Failed to post to Slack (HTTP {status})")
    except urllib.error.HTTPError as e:
        sys.exit(f"HTTP error posting to Slack: {e.code} - {e.read().decode('utf-8')}")
    except Exception as e:
        sys.exit(f"Unexpected error posting to Slack: {e}")


def main() -> None:
    repo = os.environ.get("GITHUB_REPOSITORY", "datastax/cassandra")
    webhook_url = os.environ.get("SLACK_WEBHOOK_URL")

    if not webhook_url:
        sys.exit("Error: SLACK_WEBHOOK_URL environment variable is missing.")

    print(f"Fetching open PRs for {repo}...")
    all_prs = fetch_open_prs(repo)
    team_prs = [pr for pr in all_prs if is_query_team_pr(pr)]

    print(f"Found {len(team_prs)} matching PR(s) for Query Team.")
    message = build_slack_message(repo, team_prs)
    send_to_slack(webhook_url, message)


if __name__ == "__main__":
    main()
