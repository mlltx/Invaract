"""fetch: nothing downloaded is used unless it has its listed checksum, and nothing in the repository downloads around it."""
import hashlib
import http.server
import os
import re
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parents[1]
FETCH = SCRIPTS / "fetch"
LIST = ROOT / ".github" / "downloads.txt"


class Fetch(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.source = self.dir / "source.tgz"
        self.source.write_bytes(b"the archive")
        self.url = self.source.as_uri()
        self.out = self.dir / "out.tgz"

    def fetch(self, *entries, **env):
        listed = self.dir / "downloads.txt"
        listed.write_text("# a comment\n" + "".join(f"{sum_} {url}\n" for sum_, url in entries))
        return subprocess.run([str(FETCH), self.url, str(self.out)], env=dict(os.environ, INVARACT_DOWNLOADS=str(listed), **env),
                              capture_output=True, text=True)

    def test_a_file_with_its_listed_checksum_is_kept(self):
        for algorithm in (hashlib.sha256, hashlib.sha512):
            with self.subTest(algorithm):
                self.out.unlink(missing_ok=True)
                result = self.fetch((algorithm(b"something else").hexdigest(), self.url + ".other"),
                                    (algorithm(b"the archive").hexdigest(), self.url))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.out.read_bytes(), b"the archive")

    def test_a_file_with_another_checksum_is_refused_and_not_kept(self):
        self.out.write_bytes(b"what was there before")
        result = self.fetch((hashlib.sha256(b"another archive").hexdigest(), self.url))
        self.assertEqual(result.returncode, 1)
        self.assertIn("not the file that was expected", result.stderr)
        self.assertEqual(self.out.read_bytes(), b"what was there before")
        self.assertEqual(list(self.dir.glob("*.unchecked")), [])

    def test_a_url_that_is_not_listed_is_refused(self):
        result = self.fetch((hashlib.sha256(b"the archive").hexdigest(), self.url + "x"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("has no checksum", result.stderr)
        self.assertFalse(self.out.exists())

    def test_a_url_listed_twice_or_with_something_that_is_no_checksum_is_refused(self):
        good = hashlib.sha256(b"the archive").hexdigest()
        self.assertEqual(self.fetch((good, self.url), (good, self.url)).returncode, 1)
        self.assertEqual(self.fetch(("abc", self.url)).returncode, 1)
        self.assertFalse(self.out.exists())

    def test_a_download_that_fails_leaves_nothing(self):
        self.source.unlink()
        self.assertNotEqual(self.fetch((hashlib.sha256(b"the archive").hexdigest(), self.url)).returncode, 0)
        self.assertFalse(self.out.exists())

    def serve(self, *statuses):
        """Fetches from a server that answers each request with the next of ``statuses`` (0: drops the connection, -1: in the
        middle of the file); returns the result and how many requests it had."""
        left, asked = list(statuses), []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                asked.append(self.path)
                status = left.pop(0) if left else 500
                if status == 0:
                    return
                self.send_response(status if status > 0 else 200)
                self.send_header("Content-Length", str(len(b"the archive")))
                self.end_headers()
                if status < 0:
                    self.wfile.write(b"the")
                    return
                self.wfile.write(b"the archive")

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}/a.tgz"
        return self.fetch((hashlib.sha256(b"the archive").hexdigest(), self.url)), len(asked)

    def test_a_server_that_is_briefly_unavailable_is_asked_again(self):
        result, asked = self.serve(503, 502, 200)
        self.assertEqual((result.returncode, asked), (0, 3), result.stderr)
        self.assertEqual(self.out.read_bytes(), b"the archive")

    def test_a_server_that_drops_the_connection_is_asked_again(self):
        result, asked = self.serve(0, -1, 200)
        self.assertEqual((result.returncode, asked), (0, 3), result.stderr)
        self.assertEqual(self.out.read_bytes(), b"the archive")

    def fetch_with_curl(self, url, answers):
        """Fetches ``url`` with a curl that answers by address: a file's content, or the code it fails with. Returns the result
        and the addresses asked, in order."""
        bin_, asked = self.dir / "bin", self.dir / "asked"
        bin_.mkdir()
        does = {address: f"exit {a}" if isinstance(a, int) else f"printf %s '{a}' > \"$out\"" for address, a in answers.items()}
        cases = "".join(f"  {address}) {what} ;;\n" for address, what in does.items())
        (bin_ / "curl").write_text(f'#!/usr/bin/env bash\nurl="${{@: -3:1}}"; out="${{@: -1}}"\necho "$url" >> {asked}\ncase "$url" in\n{cases}  *) exit 22 ;;\nesac\n')
        (bin_ / "sleep").write_text("#!/bin/sh\n")
        for tool in bin_.iterdir():
            tool.chmod(0o755)
        self.url = url
        result = self.fetch((hashlib.sha256(b"the archive").hexdigest(), url), PATH=f"{bin_}{os.pathsep}{os.environ['PATH']}")
        return result, asked.read_text().split()

    ARCHIVE, NETWORK = "https://archive.apache.org/dist/spark/a.tgz", "https://dlcdn.apache.org/spark/a.tgz"

    def test_what_apaches_archive_does_not_give_its_download_network_does(self):
        result, asked = self.fetch_with_curl(self.ARCHIVE, {self.ARCHIVE: 35, self.NETWORK: "the archive"})
        self.assertEqual((result.returncode, asked), (0, [self.ARCHIVE, self.NETWORK]), result.stderr)
        self.assertEqual(self.out.read_bytes(), b"the archive")

    def test_the_download_network_is_held_to_the_same_checksum(self):
        result, _ = self.fetch_with_curl(self.ARCHIVE, {self.ARCHIVE: 28, self.NETWORK: "something else"})
        self.assertEqual(result.returncode, 1)
        self.assertFalse(self.out.exists())

    def test_a_file_neither_gives_fails_in_the_end(self):
        result, asked = self.fetch_with_curl(self.ARCHIVE, {self.ARCHIVE: 35, self.NETWORK: 22})
        self.assertEqual((result.returncode, asked), (35, [self.ARCHIVE, self.NETWORK] * 7))
        self.assertFalse(self.out.exists())

    def test_only_apaches_archive_has_another_address(self):
        elsewhere = "https://example.com/dist/a.tgz"
        result, asked = self.fetch_with_curl(elsewhere, {elsewhere: 56})
        self.assertEqual((result.returncode, set(asked)), (56, {elsewhere}))

    def test_a_file_that_is_not_there_fails_at_once(self):
        result, asked = self.serve(404, 200)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(asked, 1)
        self.assertFalse(self.out.exists())


#: the files whose commands CI, the Docker image, the Codespace and the dev scripts run
def scripts():
    for pattern in (".github/workflows/*.yml", ".github/actions/*/action.yml", ".github/scripts/*", "docker/*", ".devcontainer/*.sh", "dev/*"):
        for path in sorted(ROOT.glob(pattern)):
            if path.is_file() and path != FETCH and not path.name.startswith("test_"):
                yield path


def downloads(text):
    """The commands in ``text`` that download something with curl or wget, continued lines joined. A request to this machine
    or to a service a script started is not one: it says so by naming no https:// address and writing no file."""
    commands = re.sub(r"\\\n", " ", re.sub(r"(?m)^\s*#.*$", "", text)).splitlines()
    return [c.strip() for c in commands if re.search(r"\b(curl|wget)\s+-", c)
            and (re.search(r"https?://(?!localhost|127\.)", c) or re.search(r"\s-(o|O|[a-zA-Z]*[oO])\s+(?!/dev/null)\S", c) or "wget" in c)]


class Everywhere(unittest.TestCase):
    def test_nothing_downloads_around_fetch(self):
        for path in scripts():
            with self.subTest(str(path.relative_to(ROOT))):
                self.assertEqual(downloads(path.read_text(encoding="utf-8")), [])

    def test_the_check_above_finds_a_download(self):
        for command in ('curl -fsSL "$URL" -o spark.tgz', "RUN curl -fsSL https://example.com/a.tgz \\\n  | tar xz", "wget -q $URL -O a",
                        "wget -q $URL"):
            self.assertEqual(len(downloads(command)), 1, command)
        for command in ('curl -s -o /dev/null -w "%{http_code}" "$REGISTRY_URL/contracts"', "# curl -fsSL https://example.com -o a",
                        "apt-get install -y curl \\\n  ca-certificates"):
            self.assertEqual(downloads(command), [], command)

    def test_every_listed_download_is_well_formed_and_pinned(self):
        entries = [line.split() for line in LIST.read_text().splitlines() if line and not line.startswith("#")]
        self.assertTrue(entries)
        for entry in entries:
            self.assertEqual(len(entry), 2, entry)
            self.assertRegex(entry[0], r"^([0-9a-f]{64}|[0-9a-f]{128})$")
            self.assertRegex(entry[1], r"^https://")
            self.assertNotRegex(entry[1], r"/(master|main|latest)/", "an address whose content changes")


if __name__ == "__main__":
    unittest.main()
