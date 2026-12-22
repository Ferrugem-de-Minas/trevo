#!/bin/sh
# Builds the JAR and tests it against the databases of dev/docker-compose.yml.
# JAVA chooses the Java that runs the driver, which can be older or newer than the JDK.
set -eu
cd "$(dirname "$0")/.."
jdbc/build.sh
rm -rf dist/test
mkdir -p dist/test
dev/drivers.sh dist/drivers
javac -encoding UTF-8 -cp "$(ls dist/trevo-jdbc-*.jar)" -d dist/test jdbc/test/DriverTest.java
"${JAVA:-java}" "-Dh2=$(ls dist/drivers/h2-*.jar)" -cp "$(ls dist/trevo-jdbc-*.jar):dist/test" DriverTest
