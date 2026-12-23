#!/bin/bash
set -e

echo "=== Spark Plugin Dev Environment Setup ==="

# Both downloads are checked against .github/downloads.txt
FETCH="$(cd "$(dirname "$0")/.." && pwd)/.github/scripts/fetch"
DOWNLOADS="$(mktemp -d)"
SUDO=""
[ "$(id -u)" -eq 0 ] || SUDO="sudo"

# Install sbt (its launcher: each module's build names the sbt it runs)
echo "Installing sbt..."
SBT_VERSION="1.9.8"
if [ ! -d "/opt/sbt" ]; then
  "$FETCH" "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" "$DOWNLOADS/sbt.tgz"
  $SUDO tar -xzf "$DOWNLOADS/sbt.tgz" -C /opt
  $SUDO ln -sf /opt/sbt/bin/sbt /usr/local/bin/sbt
fi

# Install Spark (for spark-submit)
echo "Installing Apache Spark..."
SPARK_VERSION="3.5.9"
HADOOP_VERSION="3"
SPARK_DIST="spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz"
SPARK_URL="https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_DIST}"

if [ ! -d "/opt/spark" ]; then
  "$FETCH" "$SPARK_URL" "$DOWNLOADS/spark.tgz"
  $SUDO mkdir -p /opt/spark
  $SUDO tar -xzf "$DOWNLOADS/spark.tgz" -C /opt/spark --strip-components=1
fi
rm -rf "$DOWNLOADS"

# Set environment variables
cat >> ~/.bashrc << 'EOF'
export SPARK_HOME="/opt/spark"
export PATH="$SPARK_HOME/bin:$PATH"
EOF

source ~/.bashrc

# Verify installations
echo "Verifying installations..."
java -version
sbt --version
spark-submit --version

echo "=== Setup Complete ==="
echo "Ready for Spark plugin development!"
