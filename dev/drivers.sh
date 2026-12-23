#!/bin/sh
# Downloads the JDBC drivers that the tests use, to the directory given.
# "all" adds the ones of the servers in dev/servers.yml.
set -eu
mkdir -p "$1"
cd "$1"
get() { [ -f "$(basename "$1")" ] || curl -fsSLO --retry 6 --retry-delay 20 "https://repo1.maven.org/maven2/$1"; }
get com/h2database/h2/2.3.232/h2-2.3.232.jar
get org/hsqldb/hsqldb/2.7.4/hsqldb-2.7.4.jar
get org/apache/derby/derby/10.16.1.1/derby-10.16.1.1.jar
get org/apache/derby/derbyshared/10.16.1.1/derbyshared-10.16.1.1.jar
# Access files.
get io/github/spannm/ucanaccess/5.1.3/ucanaccess-5.1.3-uber.jar
if [ "${2:-}" = all ]; then
  get com/oracle/database/jdbc/ojdbc11/23.5.0.24.07/ojdbc11-23.5.0.24.07.jar
  get com/ibm/db2/jcc/11.5.9.0/jcc-11.5.9.0.jar
  get com/microsoft/sqlserver/mssql-jdbc/12.8.1.jre11/mssql-jdbc-12.8.1.jre11.jar
  # Also talks to Sybase.
  get net/sourceforge/jtds/jtds/1.3.1/jtds-1.3.1.jar
  # This one has its dependencies inside, and is not in Maven Central.
  bundle=cassandra-jdbc-wrapper-4.16.9-bundle.jar
  [ -f $bundle ] || curl -fsSLO --retry 6 --retry-delay 20 "https://github.com/ing-bank/cassandra-jdbc-wrapper/releases/download/v4.16.9/$bundle"
fi
