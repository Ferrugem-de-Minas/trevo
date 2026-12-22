#!/bin/sh
# Builds dist/trevo-jdbc-VERSION.jar with the engines found in dist/native/PLATFORM/.
# Without any, compiles one for this computer. Needs a JDK 11 or newer and Python 3.
set -eu
cd "$(dirname "$0")/.."
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
if [ ! -d dist/native ]; then
  cargo build --release --locked
  os=$(uname -s | tr '[:upper:]' '[:lower:]' | sed 's/darwin/macos/')
  arch=$(uname -m | sed 's/aarch64/arm64/')
  mkdir -p "dist/native/$os-$arch"
  cp target/release/trevo "dist/native/$os-$arch/"
fi
rm -rf dist/classes
mkdir -p dist/classes
find jdbc/src -name '*.java' > dist/sources.txt
javac --release 11 -Xlint:all -Werror -encoding UTF-8 -d dist/classes @dist/sources.txt
cp -r jdbc/resources/. dist/classes/
mkdir -p dist/classes/META-INF
cp LICENSE NOTICE dist/classes/META-INF/
"$(command -v python3 || command -v python)" jdbc/licenses.py > dist/classes/META-INF/THIRD_PARTY_LICENSES.txt
cp -r dist/native dist/classes/native
printf 'Implementation-Title: Trevo JDBC\nImplementation-Version: %s\nMain-Class: io.github.ferrugemdeminas.trevo.Main\n' "$version" > dist/manifest.txt
jar --create --file "dist/trevo-jdbc-$version.jar" --manifest dist/manifest.txt -C dist/classes .
rm -rf dist/classes dist/sources.txt dist/manifest.txt
ls -l "dist/trevo-jdbc-$version.jar"
