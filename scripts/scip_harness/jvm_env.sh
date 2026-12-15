#!/usr/bin/env bash
# jvm_env.sh <command...>: run a JVM build command with the job's relay wired into
# each JVM tool, then exec it. Maven reads no proxy variable: it gets the relay as
# settings.xml proxies under $HOME/.m2, with user.home pointed at $HOME (the JVM takes
# user.home from the password database, whose home a sandboxed job cannot see). The
# JVM's own downloads (the Maven wrapper's downloader, coursier) read the
# http(s).proxyHost system properties. Only the sandbox's relay form is wired
# (http://127.0.0.1:<port>), and a file is written into HOME only when JVM_OWN_HOME
# says HOME belongs to this pass.
set -euo pipefail
JVM_PROXY=""
host=""
port=""
if [[ "${HTTPS_PROXY:-}" =~ ^http://127\.0\.0\.1:([0-9]+)/?$ ]]; then
  host=127.0.0.1
  port=${BASH_REMATCH[1]}
  JVM_PROXY="-Dhttp.proxyHost=$host -Dhttp.proxyPort=$port -Dhttps.proxyHost=$host -Dhttps.proxyPort=$port"
  if [[ "${JVM_OWN_HOME:-}" == "1" ]]; then
    mkdir -p "$HOME/.m2"
    cat >"$HOME/.m2/settings.xml" <<EOF
<settings>
  <proxies>
    <proxy><id>relay-https</id><active>true</active><protocol>https</protocol><host>$host</host><port>$port</port></proxy>
    <proxy><id>relay-http</id><active>true</active><protocol>http</protocol><host>$host</host><port>$port</port></proxy>
  </proxies>
</settings>
EOF
  fi
elif [[ -n "${HTTPS_PROXY:-}" ]]; then
  echo "jvm_env: HTTPS_PROXY is not the sandbox relay; it is not wired into Maven, Gradle or sbt" >&2
fi
MAVEN_OPTS="${MAVEN_OPTS:+$MAVEN_OPTS }${JVM_PROXY:+$JVM_PROXY }-Duser.home=$HOME"
export MAVEN_OPTS
exec "$@"
