#!/usr/bin/env bash
# Publishes the Spark adapter's jars as their own release, `spark-v<version>`, each with a SHA-256 checksum beside it: the one for
# Spark 3.5 (invaract-spark-adapter-<version>.jar), and one for each Spark 4 release it is built for
# (invaract-spark-adapter-4.1_2.13-<version>.jar, as Delta and Iceberg name theirs).
#
# Run after the jar has been built and checked. The version is the built jar's own name, so it is whatever
# spark-adapter/build.sbt says. A release that already exists is left exactly as it is: a published version never
# changes, so a change that should reach users needs a new version. The release's notes come from
# docs/releases/spark-<version>.md, and a version without them is not released. Nor is one whose code the nightly mutation
# tests have not passed on: it is held, without failing the run, and the next push to main, or a manual run of the workflow,
# releases it once they have.
#
# Environment: JAR_SHA (the tested commit the release is cut from), `gh`'s GH_TOKEN and GH_REPO, and GITHUB_REPOSITORY.
set -euo pipefail

jars=(spark-adapter/target/scala-2.12/invaract-spark-adapter-[0-9]*.jar)
if [ "${#jars[@]}" -ne 1 ] || [ ! -f "${jars[0]}" ]; then
  echo "expected exactly one spark-adapter jar, found: ${jars[*]}" >&2
  exit 1
fi
jar="${jars[0]}"
name="$(basename "$jar")"
version="${name#invaract-spark-adapter-}"
version="${version%.jar}"
tag="spark-v$version"

# A jar for Spark 4 is part of the version: without it, or with another version's, there is no release.
spark4=(spark-adapter/target/spark-4.*/assembly/invaract-spark-adapter-4.*.jar)
for each in "${spark4[@]}"; do
  case "$(basename "$each")" in
    invaract-spark-adapter-4.*_2.13-"$version".jar) [ -f "$each" ] && continue ;;
  esac
  echo "expected the Spark 4 jar of version $version, found: $each" >&2
  exit 1
done

if gh release view "$tag" >/dev/null 2>&1; then
  echo "$tag already exists and is left unchanged"
  exit 0
fi

notes="docs/releases/spark-$version.md"
if [ ! -f "$notes" ]; then
  echo "$notes is missing: write what this version changes before it can be released" >&2
  exit 1
fi

if ! mutation="$("$(dirname "$0")/ci_scope.py" mutation-passed)"; then
  echo "::warning title=$tag is held::$mutation"
  exit 0
fi

out="$(mktemp -d)"
cp "$jar" "${spark4[@]}" "$out/"
(cd "$out" && for each in *.jar; do sha256sum "$each" > "$each.sha256"; done)

gh release create "$tag" --target "$JAR_SHA" --title "Invaract for Spark $version" --notes-file "$notes" \
  "$out"/*.jar "$out"/*.sha256
echo "published $tag"
