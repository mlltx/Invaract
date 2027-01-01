#!/usr/bin/env python3
"""Which documentation sites a pull request changes, and its one comment linking to their previews (preview-docs.yml).

  docs_preview.py sites      user=true|false and contributor=true|false, for $GITHUB_OUTPUT
  docs_preview.py comment    post or update the comment; left alone when it would say the same
  docs_preview.py remove     delete it (the pull request is closed)

`sites` and `comment` read BASE_SHA and HEAD_SHA; `comment` also USER_RESULT, USER_URL, CONTRIBUTOR_RESULT and CONTRIBUTOR_URL
(how each site's deploy step ended, and where it put the preview) and RUN_URL. To post: GH_TOKEN, GITHUB_REPOSITORY and PR.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from scan_comment import gh

ROOT = Path(__file__).resolve().parents[2]
MARKER = "<!-- invaract-docs-preview -->"
LISTED = 100
SITES = {"user": "User documentation", "contributor": "Contributor documentation"}
# a change to how previews are made previews both sites
SHARED = (".github/workflows/preview-docs.yml", ".github/scripts/docs_preview.py")
USER = ("docs-site/", "contract/schema/",
        "pythonio-adapter/src/test/resources/protocol/")  # the replies docs-site/scripts/check-schemas.mjs checks
CONTENT = {"user": "docs-site/src/content/docs/", "contributor": "contributor-docs/src/content/docs/"}


def mirrored(sync=ROOT / "contributor-docs/scripts/sync-docs.mjs"):
    """{source file: its page's slug} of the repository's own documents the contributor site shows."""
    return dict(re.findall(r"src: '([^']+)',\s*slug: '([^']+)'", sync.read_text(encoding="utf-8")))


def changed(base, head):
    """[(status letter, path)] of what the pull request itself changes, not what main has gained since."""
    out = subprocess.run(["git", "-c", "core.quotePath=false", "diff", "--name-status", "--no-renames", f"{base}...{head}"],
                         check=True, capture_output=True, text=True, cwd=ROOT).stdout
    return [tuple(line.split("\t", 1)) for line in out.splitlines()]


def sites(files, mirror):
    paths = [path for _, path in files]
    shared = any(p in SHARED for p in paths)
    return {"user": shared or any(p.startswith(USER) for p in paths),
            "contributor": shared or any(p.startswith("contributor-docs/") or p in mirror for p in paths)}


def slug(site, path, mirror):
    """The page `path` is the text of, as its site's address spells it, or None."""
    if site == "contributor" and path in mirror:
        return mirror[path]
    page = re.fullmatch(re.escape(CONTENT[site]) + r"(.+)\.mdx?", path)
    return re.sub(r"(^|/)index$", "", page.group(1)) if page else None


def pages(site, files, mirror):
    """[(name, slug)] of the site's pages whose text changed; a deleted one has nothing to link to."""
    found = [(path, slug(site, path, mirror)) for status, path in files if status != "D"]
    return [(path.removeprefix(CONTENT[site]), page) for path, page in found if page is not None]


def section(site, result, url, changed_pages, run_url):
    if result != "success":
        return f"❌ **{SITES[site]}** has no new preview: [the run]({run_url}) says why."
    url = url.rstrip("/")
    head = f"**[{SITES[site]}]({url}/)**"
    if not changed_pages:
        return f"{head} · no page's text changed"
    lines = [f"- [`{name}`]({url}/{page + '/' if page else ''})" for name, page in changed_pages[:LISTED]]
    if len(changed_pages) > LISTED:
        lines.append(f"- and {len(changed_pages) - LISTED} more")
    count = f"{len(changed_pages)} page{'s' if len(changed_pages) > 1 else ''} changed"
    return f"{head}\n\n<details>\n<summary>{count}</summary>\n\n" + "\n".join(lines) + "\n\n</details>"


def compose(files, mirror, results, urls, run_url):
    """The comment, or None when the pull request changes neither site."""
    sections = [section(site, results[site], urls[site], pages(site, files, mirror), run_url)
                for site, due in sites(files, mirror).items() if due]
    return "\n\n".join([f"{MARKER}\n### 📚 Documentation preview", *sections]) + "\n" if sections else None


def post(body):
    """Makes the pull request's comment say `body`; None deletes it."""
    issues = f"repos/{os.environ['GITHUB_REPOSITORY']}/issues"
    found = [json.loads(line) for line in
             gh("--paginate", f"{issues}/{os.environ['PR']}/comments?per_page=100",
                "--jq", f'.[] | select(.user.type == "Bot" and (.body | startswith("{MARKER}"))) | {{id, body}}').splitlines()]
    if body is None:
        for comment in found:
            gh("-X", "DELETE", f"{issues}/comments/{comment['id']}")
        return "Deleted the comment." if found else "No comment to delete."
    if found and found[0]["body"].replace("\r\n", "\n").strip() == body.strip():
        return "The comment already says this."
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "body.md"
        path.write_text(body, encoding="utf-8")
        if found:
            gh("-X", "PATCH", f"{issues}/comments/{found[0]['id']}", "-F", f"body=@{path}")
            return "Updated the comment."
        gh("-X", "POST", f"{issues}/{os.environ['PR']}/comments", "-F", f"body=@{path}")
        return "Commented on the pull request."


def main(argv):
    env = os.environ
    if argv[1:] == ["remove"]:
        print(post(None))
        return 0
    files, mirror = changed(env["BASE_SHA"], env["HEAD_SHA"]), mirrored()
    if argv[1:] == ["sites"]:
        for site, due in sites(files, mirror).items():
            print(f"{site}={str(due).lower()}")
    elif argv[1:] == ["comment"]:
        results = {site: env[f"{site.upper()}_RESULT"] for site in SITES}
        urls = {site: env[f"{site.upper()}_URL"] for site in SITES}
        print(post(compose(files, mirror, results, urls, env["RUN_URL"])))
    else:
        print(__doc__, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
