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

# The window, and the plugin in a real SQuirreL. Both need a display.
if [ -n "${DISPLAY:-}" ]; then
  jar=$(ls dist/trevo-jdbc-*.jar)
  squirrel="dist/squirrel/squirrel-sql.jar:dist/squirrel/lib/*"
  rm -rf dist/window dist/window-test
  mkdir -p dist/window dist/window-test
  javac -encoding UTF-8 -cp "$jar:$squirrel" -d dist/window-test $(find jdbc/test/io jdbc/test/squirrel -name '*.java')
  "${JAVA:-java}" "-Djava.util.prefs.userRoot=dist/window" -cp "$jar:dist/window-test" io.github.ferrugemdeminas.trevo.StudioTest dist/window
  # A copy, so that the plugin doesn't stay where the build looks for SQuirreL.
  cp -r dist/squirrel dist/window/squirrel
  mkdir -p dist/window/squirrel/plugins dist/window/settings
  cp "$jar" dist/window/squirrel/plugins/trevo.jar
  "${JAVA:-java}" "-Djava.util.prefs.userRoot=dist/window" -cp "dist/window/squirrel/squirrel-sql.jar:dist/window/squirrel/lib/*:dist/window-test" \
    io.github.ferrugemdeminas.trevo.SquirrelTest "$PWD/dist/window/example/trevo.toml" \
    --squirrel-home "$PWD/dist/window/squirrel" --user-settings-dir "$PWD/dist/window/settings" --no-splash
fi
