# A canary for CodeQL's Python analysis (sast_scan.py): CodeQL must report this path injection, because an analysis that has
# silently stopped detecting anything looks exactly like a clean one. Never imported or run, and not part of the real scan.
from flask import Flask, request

app = Flask(__name__)


@app.route("/file")
def read_file():
    path = request.args.get("path")
    return open(path).read()
