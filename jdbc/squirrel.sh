#!/bin/sh
# Downloads SQuirreL SQL Client to the directory given: the plugin is compiled and tested with it.
set -eu
[ -f "$1/squirrel-sql.jar" ] && exit
version=5.2.0
mkdir -p "$1"
curl -fsSL --retry 6 --retry-delay 20 -o "$1.zip" \
  "https://github.com/squirrel-sql-client/squirrel-sql-stable-releases/releases/download/$version-a_plainzip/squirrelsql-$version-base.zip"
"$(command -v python3 || command -v python)" -c "import sys, zipfile; zipfile.ZipFile(sys.argv[1]).extractall(sys.argv[2])" "$1.zip" "$1.part"
mv "$1.part/squirrelsql-$version-base/"* "$1/"
rm -rf "$1.zip" "$1.part"
