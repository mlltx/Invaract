#!/bin/bash
# Shared helpers for dev/test, dev/regression, and dev/dry-run. Not meant to
# be run directly — source it after cd-ing to the repo root.

# INVARACT_TEST_SPARK_VERSION=4.1.4: the harness built for Spark 4, to run on a Spark 4 install (whose bin has to be on PATH).
# ADAPTER_JAR_PATTERN is the jar users install (`spark-adapter`'s assembly). Its name carries its version, so it is looked for, not
# written here again; `sbt clean` leaves one.
BUILT_IN="target/scala-2.12"
ADAPTER_JAR_PATTERN="spark-adapter/target/scala-2.12/invaract-spark-adapter-[0-9]*.jar"
case "${INVARACT_TEST_SPARK_VERSION:-}" in
  4.*)
    SPARK_LINE="$(echo "$INVARACT_TEST_SPARK_VERSION" | cut -d. -f1,2)"
    BUILT_IN="target/spark-$SPARK_LINE/scala-2.13"
    ADAPTER_JAR_PATTERN="spark-adapter/target/spark-$SPARK_LINE/assembly/invaract-spark-adapter-${SPARK_LINE}_*.jar"
    ;;
esac
PLUGIN_JAR="plugin/$BUILT_IN/invaract-spark-plugin-0.2.0.jar"
RUNNER_JAR="runner/$BUILT_IN/invaract-spark-runner.jar"

# ANSI color codes every dev/ script's console output uses.
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

_dev_failure_message="Script failed"

_dev_cleanup_trap() {
  local exit_code=$?
  if [ $exit_code -ne 0 ]; then
    echo -e "${RED}✕ ${_dev_failure_message}${NC}"
  fi
  return $exit_code
}

# install_failure_trap MESSAGE
#
# Registers an EXIT trap that prints MESSAGE (prefixed with ✕, in red) only
# if the script exits non-zero, then preserves that exit code — the same
# cleanup()/trap pattern dev/test and dev/regression each still define
# inline (their own `cleanup()` functions); dev/dry-run uses this shared
# version instead of a third inline copy.
install_failure_trap() {
  _dev_failure_message="$1"
  trap _dev_cleanup_trap EXIT
}

# run_demo_job_harness INPUT OUTPUT REPORT [CONTRACT] [EXTRA_ARG...]
#
# Runs DemoJobHarness (the example Spark job / test harness — see its class
# doc in runner/src/main/scala/com/invaract/runner/DemoJobHarness.scala; it
# is not Invaract's verification engine, just the job that exercises it).
# Any arguments beyond CONTRACT are passed straight through after it — used
# by dev/dry-run to append `--dry-run`, which DemoJobHarness recognizes
# anywhere in its argument list.
run_demo_job_harness() {
  # Unquoted from the contract on: an empty one is no argument at all.
  submit_spark_job com.invaract.runner.DemoJobHarness "$RUNNER_JAR" "$PLUGIN_JAR" "$1" "$2" "$3" ${4:-} "${@:5}"
}

# submit_spark_job CLASS APP_JAR DEPENDENCY_JAR [ARG...]
#
# Runs a Spark job via spark-submit when it's on PATH, falling back to a
# manually-flagged `java -cp` invocation otherwise. No argument may contain a
# space. Read from the environment, all optional:
#
#   SPARK_SUBMIT_MASTER      the master (default local[*])
#   SPARK_SUBMIT_EXTRA_CONF  space-separated spark.<key>=<value> pairs, applied
#     as spark-submit --conf entries, or -D<key>=<value> JVM system properties
#     under the plain `java -cp` fallback below - SparkConf's default
#     constructor reads spark.*-prefixed system properties the exact same way
#     spark-submit's own --conf sets them, so both paths configure the
#     resulting SparkSession identically.
#   SPARK_SUBMIT_EXTRA_JARS  colon-separated extra jar paths (dev/registry-demo
#     uses it to add registry-client's own assembly jar exactly the way a real
#     job would via --jars, per docs/CONTRACT_REGISTRY.md §7 - never a compile
#     dependency of runner/spark-adapter).
#
# On Windows (git-bash/MSYS, $OSTYPE=msys), Spark's bin/spark-submit is a
# bash script whose bin/spark-class internals call `ps -o`, which
# git-bash's `ps` doesn't support ("bad array subscript" a few lines
# later, once the command array never gets built). Spark ships a native
# bin/spark-submit.cmd launcher for exactly this — use it instead when
# present. It needs SPARK_HOME as a real Windows path (D:\...), not
# git-bash's POSIX form (/d/...), which is why cygpath -w wraps it here
# but nowhere else in this repo's scripts.
submit_spark_job() {
  local class="$1" app_jar="$2" dependency_jar="$3"
  shift 3
  local master="${SPARK_SUBMIT_MASTER:-local[*]}"

  # Plain word-split strings, not bash arrays: dev/regression runs under
  # `set -u`, and macOS's default /bin/bash (still 3.2, Apple ships it
  # GPLv2-only and hasn't upgraded) throws "unbound variable" expanding
  # "${arr[@]}" on a zero-length array under nounset - confirmed the hard
  # way by a real CI failure on macos-latest, not assumed.
  local conf_args="" java_props="-Dspark.master=$master"
  for kv in ${SPARK_SUBMIT_EXTRA_CONF:-}; do
    conf_args="$conf_args --conf $kv"
    java_props="$java_props -D$kv"
  done

  # Comma-joined for spark-submit's own --jars syntax; OS-appropriate
  # classpath separator for the java -cp fallback below.
  local extra_jars="" cp_extra=""
  local cp_sep=":"
  [[ "$OSTYPE" == "msys" || "$OSTYPE" == "cygwin" ]] && cp_sep=";"
  if [ -n "${SPARK_SUBMIT_EXTRA_JARS:-}" ]; then
    extra_jars=",${SPARK_SUBMIT_EXTRA_JARS}"
    cp_extra="${cp_sep}${SPARK_SUBMIT_EXTRA_JARS//:/$cp_sep}"
  fi

  if [[ "$OSTYPE" == "msys" || "$OSTYPE" == "cygwin" ]] && command -v spark-submit.cmd &> /dev/null; then
    # The jars go in as `local:` URIs, which Spark reads from the disk. A plain path makes the driver serve each jar over the
    # network and the executor, in the same process here, download it back; on GitHub's Windows runners that download sometimes
    # never finishes, and the job fails 10 minutes later ("unable to send heartbeats to driver"). Three slashes, so that git-bash
    # sees a URL and does not rewrite it as a list of paths.
    local dependency_uri app_uri
    dependency_uri="local:///$(cygpath -ma "$dependency_jar")"
    app_uri="local:///$(cygpath -ma "$app_jar")"
    SPARK_HOME="$(cygpath -w "$SPARK_HOME")" \
      spark-submit.cmd \
        --class "$class" \
        --master "$master" \
        --jars "$dependency_uri$extra_jars" \
        $conf_args \
        "$app_uri" \
        "$@"
  elif command -v spark-submit &> /dev/null; then
    spark-submit \
      --class "$class" \
      --master "$master" \
      --jars "$dependency_jar$extra_jars" \
      $conf_args \
      "$app_jar" \
      "$@"
  else
    # spark-submit's own launch scripts inject the --add-opens flags Spark
    # needs on JDK 17+ (see plugin/build.sbt and spark-adapter/build.sbt
    # for the same fix applied to `sbt test`); this fallback bypasses
    # spark-submit entirely, so it needs those flags reproduced explicitly,
    # and Spark itself: the runner jar does not carry it, so its build writes
    # where Spark's jars are (runner/build.sbt's `sparkClasspath`). Passed as
    # an argument file (Java 9+), since that many paths are longer than a
    # Windows command line may be.
    local spark_cp="runner/$(dirname "$BUILT_IN")/spark-classpath.txt" cp_args="runner/$(dirname "$BUILT_IN")/demo-classpath.args"
    if [ ! -f "$spark_cp" ]; then
      echo "No spark-submit on PATH, and $spark_cp is missing: run ./dev/build first." >&2
      return 1
    fi
    printf -- '-cp\n"%s"\n' "$dependency_jar${cp_sep}$app_jar${cp_extra}${cp_sep}$(cat "$spark_cp")" > "$cp_args"
    java \
      $java_props \
      --add-opens=java.base/java.lang=ALL-UNNAMED \
      --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
      --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
      --add-opens=java.base/java.io=ALL-UNNAMED \
      --add-opens=java.base/java.net=ALL-UNNAMED \
      --add-opens=java.base/java.nio=ALL-UNNAMED \
      --add-opens=java.base/java.util=ALL-UNNAMED \
      --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
      --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
      --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
      --add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
      --add-opens=java.base/sun.security.action=ALL-UNNAMED \
      --add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
      "@$cp_args" "$class" \
      "$@"
  fi
}
