"""One comment for both documentation sites' previews."""
import json
import os
import unittest
from pathlib import Path
from unittest import mock

import docs_preview as d

MIRROR = {"docs/SPARK_ADAPTER.md": "design/spark-adapter", "ROADMAP.md": "project/roadmap"}
OK = {"user": "success", "contributor": "success"}
URLS = {"user": "https://p/pr-7/", "contributor": "https://p/c/pr-7"}


class DocsPreview(unittest.TestCase):
    def sites(self, *paths):
        return [site for site, due in d.sites([("M", p) for p in paths], MIRROR).items() if due]

    def text(self, *files, results=OK):
        return d.compose([f if isinstance(f, tuple) else ("M", f) for f in files], MIRROR, results, URLS, "https://run")

    def test_which_sites_a_change_previews(self):
        self.assertEqual(self.sites("docs-site/package.json"), ["user"])
        self.assertEqual(self.sites("contract/schema/contract.json"), ["user"])
        self.assertEqual(self.sites("pythonio-adapter/src/test/resources/protocol/a.json"), ["user"])
        self.assertEqual(self.sites("ROADMAP.md"), ["contributor"])
        self.assertEqual(self.sites("contributor-docs/astro.config.mjs"), ["contributor"])
        self.assertEqual(self.sites("docs/SPARK_ADAPTER.md", "docs-site/x"), ["user", "contributor"])
        self.assertEqual(self.sites(".github/workflows/preview-docs.yml"), ["user", "contributor"])
        self.assertEqual(self.sites("docs/releases/spark-0.12.2.md", "contract/src/A.scala"), [])

    def test_the_contributor_sites_own_list_is_read(self):
        mirror = d.mirrored()
        self.assertEqual(mirror["docs/SPARK_ADAPTER.md"], "design/spark-adapter")
        sync = (d.ROOT / "contributor-docs/scripts/sync-docs.mjs").read_text(encoding="utf-8")
        self.assertEqual(len(mirror), sync.count("src: '"))
        self.assertEqual([src for src in mirror if not (d.ROOT / src).is_file()], [])

    def test_both_sites_share_one_comment(self):
        text = self.text("docs-site/src/content/docs/guides/a.mdx", "docs-site/src/content/docs/reference/b.md", "docs/SPARK_ADAPTER.md")
        self.assertEqual(text, f"""{d.MARKER}
### 📚 Documentation preview

**[User documentation](https://p/pr-7/)**

<details>
<summary>2 pages changed</summary>

- [`guides/a.mdx`](https://p/pr-7/guides/a/)
- [`reference/b.md`](https://p/pr-7/reference/b/)

</details>

**[Contributor documentation](https://p/c/pr-7/)**

<details>
<summary>1 page changed</summary>

- [`docs/SPARK_ADAPTER.md`](https://p/c/pr-7/design/spark-adapter/)

</details>
""")

    def test_an_index_page_is_its_folder(self):
        text = self.text("docs-site/src/content/docs/index.mdx", "docs-site/src/content/docs/guides/index.md", "docs-site/src/content/docs/guides/my-index.md")
        for link in ("[`index.mdx`](https://p/pr-7/)", "[`guides/index.md`](https://p/pr-7/guides/)", "[`guides/my-index.md`](https://p/pr-7/guides/my-index/)"):
            self.assertIn(link, text)

    def test_a_deleted_page_previews_the_site_but_is_not_linked(self):
        text = self.text(("D", "docs-site/src/content/docs/old.md"))
        self.assertIn("**[User documentation](https://p/pr-7/)** · no page's text changed", text)
        self.assertNotIn("old", text)

    def test_one_site_that_failed_does_not_hide_the_other(self):
        for failed in ("failure", "skipped", "cancelled", ""):
            text = self.text("docs-site/x", "ROADMAP.md", results={"user": failed, "contributor": "success"})
            self.assertIn("❌ **User documentation** has no new preview: [the run](https://run) says why.", text)
            self.assertIn("**[Contributor documentation](https://p/c/pr-7/)**", text)

    def test_a_very_long_list_is_cut(self):
        text = self.text(*(f"docs-site/src/content/docs/p{i}.md" for i in range(d.LISTED + 1)))
        self.assertIn(f"{d.LISTED + 1} pages changed", text)
        self.assertEqual(text.count("- [`"), d.LISTED)
        self.assertIn("- and 1 more", text)
        self.assertNotIn("more", self.text(*(f"docs-site/src/content/docs/p{i}.md" for i in range(d.LISTED))))

    def test_neither_site_is_no_comment(self):
        self.assertIsNone(self.text("docs/releases/spark-0.12.2.md"))

    def post(self, body, *existing):
        calls = []

        def gh(*args):
            sent = next((a[len("body=@"):] for a in args if a.startswith("body=@")), None)
            calls.append((args[:3], Path(sent).read_text(encoding="utf-8") if sent else None))
            return "" if "-X" in args else "".join(json.dumps(c) + "\n" for c in existing)
        with mock.patch.object(d, "gh", gh), mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "o/r", "PR": "7"}):
            said = d.post(body)
        return said, calls[1:]

    def test_posts_once_then_updates_only_what_changed(self):
        self.assertEqual(self.post("new\n")[1], [(("-X", "POST", "repos/o/r/issues/7/comments"), "new\n")])
        self.assertEqual(self.post("new\n", {"id": 11, "body": "old"})[1], [(("-X", "PATCH", "repos/o/r/issues/comments/11"), "new\n")])
        self.assertEqual(self.post("a\nb\n", {"id": 11, "body": "a\r\nb"}), ("The comment already says this.", []))

    def test_none_deletes_it(self):
        self.assertEqual(self.post(None)[1], [])
        self.assertEqual(self.post(None, {"id": 11, "body": "x"})[1], [(("-X", "DELETE", "repos/o/r/issues/comments/11"), None)])


if __name__ == "__main__":
    unittest.main()
