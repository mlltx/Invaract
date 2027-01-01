# Self-contained image for running Invaract's contract regression pack
# (dev/regression) without installing anything locally. Mirrors
# .devcontainer/post-create.sh — same JDK 21 base, same Spark 3.5.9
# distribution — so behavior matches the Codespace dev environment.
#
# Build and run:
#   docker build -t invaract-regression -f docker/Dockerfile .
#   docker run --rm invaract-regression
#
# Or in one command: ./dev/regression-docker

FROM eclipse-temurin:21-jdk-jammy@sha256:22f88be5b263ffcbe2e2d70eeea13478a6010736146194f0bfb7f68d91d5bbf1

RUN apt-get update && apt-get install -y --no-install-recommends \
      curl \
      ca-certificates \
      python3 \
    && rm -rf /var/lib/apt/lists/*

# `fetch` downloads a file and keeps it only if it has the checksum downloads.txt lists for it
COPY --chmod=755 .github/scripts/fetch /usr/local/bin/fetch
COPY .github/downloads.txt /usr/local/share/downloads.txt
ENV INVARACT_DOWNLOADS=/usr/local/share/downloads.txt

# sbt's official "universal" distribution — a self-contained launcher that
# only needs a JVM, avoiding any ambiguity about where an installer like
# Coursier places the binary.
ENV SBT_VERSION=1.9.8
RUN fetch "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" /tmp/sbt.tgz \
    && tar -xzf /tmp/sbt.tgz -C /usr/local/share \
    && rm /tmp/sbt.tgz

# Apache Spark 3.5.9, for spark-submit — same distribution as
# .devcontainer/post-create.sh and .github/workflows/test.yml.
ENV SPARK_VERSION=3.5.9
ENV SPARK_HOME=/opt/spark
RUN fetch "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" /tmp/spark.tgz \
    && mkdir -p "$SPARK_HOME" \
    && tar -xzf /tmp/spark.tgz -C "$SPARK_HOME" --strip-components=1 \
    && rm /tmp/spark.tgz
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# `sbt` is .github/scripts/sbt-retry (see its header), here rather than above so that editing it does not
# invalidate the cached Spark download
COPY --chmod=755 .github/scripts/sbt-retry /usr/local/bin/sbt
# the wrapper then downloads from Google's mirror of Maven Central first
COPY .github/scripts/maven-mirror.repositories /usr/local/bin/sbt-repositories
ENV INVARACT_REAL_SBT=/usr/local/share/sbt/bin/sbt

WORKDIR /workspace
COPY . .

# Fetch dependencies and build every module jar at image-build time, in the
# dependency order dev/build encodes, so `docker run` only has to execute
# the regression pack rather than rebuild Scala on every invocation.
# Without the unit tests: this image proves the regression pack, and CI and
# ./dev/build run those tests outside it.
RUN SKIP_TESTS=1 ./dev/build

ENV SKIP_BUILD=1
ENTRYPOINT ["./dev/regression"]
