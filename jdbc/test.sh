#!/bin/sh
# Builds the JAR and tests it against the databases of dev/docker-compose.yml.
# JAVA chooses the Java that runs the driver, which can be older or newer than the JDK.
set -eu
cd "$(dirname "$0")/.."
jdbc/build.sh
rm -rf dist/test
mkdir -p dist/test
javac -encoding UTF-8 -d dist/test jdbc/test/DriverTest.java
"${JAVA:-java}" -cp "$(ls dist/trevo-jdbc-*.jar):dist/test" DriverTest
