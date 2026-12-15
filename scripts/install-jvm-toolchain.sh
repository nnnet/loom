#!/usr/bin/env bash
# Installs the JVM compiler tier's toolchain into one prefix: the JDK, Maven and the
# scip-java release jar at the versions scripts/code-toolchains/jvm-toolchain.env pins,
# each download checked against its checksum there. The image's jvm-builder stage runs
# it; on a source install, run it once on the host that runs the JVM harness.
#
#   install-jvm-toolchain.sh [--prefix DIR] [--arch amd64|arm64] [--pins FILE]
#
# --prefix  where the toolchain goes (default /opt/loom-jvm): never under HOME, where the
#           repository sandbox mounts no toolchain, or under the Loom checkout
# --arch    the JDK build to install (default: this machine's)
# --pins    another pins file, for assets mirrored elsewhere; its checksums still apply
#
# Exit 0 installed, 1 a download or checksum failed, 2 an argument, the pins file, the OS,
# the arch or the prefix refused. A failed download or checksum leaves an existing prefix
# as it was.
set -euo pipefail

usage() {
  echo "usage: install-jvm-toolchain.sh [--prefix DIR] [--arch amd64|arm64] [--pins FILE]" >&2
  exit 2
}

refuse() {
  echo "install-jvm-toolchain: $*" >&2
  exit 2
}

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
prefix=/opt/loom-jvm
arch=""
pins="$here/code-toolchains/jvm-toolchain.env"
while (($#)); do
  case $1 in
    --prefix | --arch | --pins)
      (($# >= 2)) && [[ -n $2 ]] || usage
      case $1 in
        --prefix) prefix=$2 ;;
        --arch) arch=$2 ;;
        *) pins=$2 ;;
      esac
      shift 2
      ;;
    *) usage ;;
  esac
done

[[ -f $pins && -r $pins ]] || refuse "no pins file at $pins"
# shellcheck source=code-toolchains/jvm-toolchain.env
source "$pins"
for pin in JDK_VERSION JDK_URL_X64 JDK_SHA256_X64 JDK_URL_AARCH64 JDK_SHA256_AARCH64 \
  MAVEN_VERSION MAVEN_URL MAVEN_SHA512 SCIP_JAVA_VERSION SCIP_JAVA_URL SCIP_JAVA_SHA256; do
  [[ -n ${!pin:-} ]] || refuse "$pins sets no $pin"
done

if [[ -z $arch ]]; then
  arch=$(uname -m)
  case $arch in
    x86_64) arch=amd64 ;;
    aarch64) arch=arm64 ;;
  esac
fi

[[ $(uname -s) == Linux ]] || refuse "Linux only, as the pinned JDK builds are; for an upload" \
  "run on macOS, install JDK 21 and Maven 3.9 or newer with your package manager, and the" \
  "scip-java jar by hand (code-index-operations.md, \"JVM toolchain\")"
case $arch in
  amd64) jdk_url=$JDK_URL_X64 jdk_sha256=$JDK_SHA256_X64 ;;
  arm64) jdk_url=$JDK_URL_AARCH64 jdk_sha256=$JDK_SHA256_AARCH64 ;;
  *) refuse "no pinned JDK for $arch" ;;
esac

# Compared resolved, so neither a link nor `..` puts the prefix under HOME or the
# checkout, which is this script's parent's parent.
prefix=$(realpath -m -- "$prefix")
checkout=$(realpath -m -- "$here/..")
for root in ${HOME:+"$(realpath -m -- "$HOME")"} "$checkout"; do
  if [[ $prefix == "$root" || $prefix == "${root%/}"/* ]]; then
    refuse "$prefix is under HOME, where the repository sandbox mounts no toolchain, or" \
      "under the Loom checkout; choose a prefix such as /opt/loom-jvm"
  fi
done
# The install replaces the prefix whole, so it takes only a directory it made before (the
# marker) or an empty one: anything else there is someone else's.
marker=.loom-jvm-toolchain
if [[ -e $prefix && ! -f $prefix/$marker ]] && ! [[ -d $prefix && -z $(ls -A -- "$prefix") ]]; then
  refuse "$prefix holds files this script did not install; remove them or choose another prefix"
fi

downloads=$(mktemp -d)
stage=""
trap 'rm -rf -- "$downloads" ${stage:+"$stage"}' EXIT

# fetch <name> <url> <file> <sha256sum|sha512sum> <checksum>
fetch() {
  if ! curl -fsSL --connect-timeout 20 --retry 5 --retry-all-errors --retry-delay 3 -o "$3" -- "$2" \
    || ! printf '%s  %s\n' "$5" "$3" | "$4" -c --status -; then
    echo "install-jvm-toolchain: $1 download or checksum failed" >&2
    exit 1
  fi
}

fetch temurin-jdk "$jdk_url" "$downloads/jdk.tar.gz" sha256sum "$jdk_sha256"
fetch apache-maven "$MAVEN_URL" "$downloads/maven.tar.gz" sha512sum "$MAVEN_SHA512"
fetch scip-java "$SCIP_JAVA_URL" "$downloads/scip-java.jar" sha256sum "$SCIP_JAVA_SHA256"

# Staged beside the prefix, on its filesystem, so the last step is a rename.
mkdir -p -- "$(dirname -- "$prefix")"
stage=$(mktemp -d -- "$prefix.new.XXXXXX")
chmod 0755 "$stage"
mkdir "$stage/jdk" "$stage/maven" "$stage/lib" "$stage/bin"
tar -xzf "$downloads/jdk.tar.gz" -C "$stage/jdk" --strip-components=1 --no-same-owner
# What no build reads: jlink's modules, the JDK's sources, man pages and demos. legal/
# stays: it carries the JDK's licence notices.
rm -rf -- "$stage/jdk/jmods" "$stage/jdk/lib/src.zip" "$stage/jdk/man" "$stage/jdk/demo"
tar -xzf "$downloads/maven.tar.gz" -C "$stage/maven" --strip-components=1 --no-same-owner
jar="scip-java-$SCIP_JAVA_VERSION.jar"
install -m 0644 "$downloads/scip-java.jar" "$stage/lib/$jar"
for tool in java javac jar; do
  ln -s "../jdk/bin/$tool" "$stage/bin/$tool"
done
ln -s ../maven/bin/mvn "$stage/bin/mvn"
# The release asset is a jar behind a shell preamble, which `java -jar` reads.
cat >"$stage/bin/scip-java" <<EOF
#!/bin/sh
# scip-java on the JDK beside it; SCIP_JAVA_OPTS carries the JVM's options (the heap)
here=\$(dirname "\$(readlink -f "\$0")")
exec "\$here/java" \${SCIP_JAVA_OPTS:-} -jar "\$here/../lib/$jar" "\$@"
EOF
chmod 0755 "$stage/bin/scip-java"
installed="JDK $JDK_VERSION, Maven $MAVEN_VERSION, scip-java $SCIP_JAVA_VERSION"
echo "$installed" >"$stage/$marker"

rm -rf -- "$prefix"
mv -- "$stage" "$prefix"
stage=""
echo "installed $installed into $prefix; put $prefix/bin first on PATH where the JVM harness runs"
