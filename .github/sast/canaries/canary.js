// A canary for CodeQL's JavaScript and TypeScript analysis (sast_scan.py): CodeQL must report this path injection, because an
// analysis that has silently stopped detecting anything looks exactly like a clean one. Never run, and not part of the real scan.
const express = require("express");
const fs = require("fs");

const app = express();

app.get("/file", (req, res) => {
  const path = req.query.path;
  res.send(fs.readFileSync(path, "utf8"));
});
