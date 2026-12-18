#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# MongoDB runs as a one-node replica set on a private loopback, so transactions work. The benchmarks clear their collections.
image=mongo@sha256:e0ce8c35124d4a9f9785532d1f268f39e9728ffa1cb38f46fa482436424c4bd3
tools=ubuntu:24.04
docker=${DOCKER_CLI:-docker}
jdk=${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")}
out=${RESULTS_DIR:-"target/jmh-$(date -u +%Y%m%dT%H%M%SZ)"}
mkdir -p "$(dirname "$out")"
mkdir "$out"
out=$(realpath "$out")
echo "Saving results in $out"
mkdir "$out/lib"
test -x "$jdk/bin/javac"
"$docker" info --format '{{.OperatingSystem}} {{.KernelVersion}} {{.ServerVersion}}' > "$out/engine.txt"
git rev-parse HEAD > "$out/revision.txt"
"$jdk/bin/java" -version 2> "$out/java.txt"

sbt 'export benchmarks/Jmh/fullClasspathAsJars; export clientBenchmarks/Jmh/fullClasspathAsJars' > "$out/build.log" 2>&1 || { tail -20 "$out/build.log"; exit 1; }
python3 - "$out" <<'PY'
from pathlib import Path
import os, shutil, sys
out = Path(sys.argv[1])
lines = (out / "build.log").read_text().splitlines()
jars = {item for s in lines if s.startswith("List(") and s.endswith(")") for item in s[5:-1].split(", ")}
roots = {"OUT": Path("target/out"), "CSR_CACHE": Path(os.getenv("COURSIER_CACHE", Path.home()/".cache/coursier/v1")),
         "SBT_BOOT": Path.home()/".sbt/boot"}
for item in sorted(jars):
    for key, root in roots.items():
        item = item.replace("$" + "{" + key + "}", str(root))
    jar = Path(item.split(">sha256-",1)[0])
    dest = out / "lib" / jar.name
    if dest.exists() and dest.read_bytes() != jar.read_bytes():
        raise SystemExit(f"Conflicting jars named {jar.name}")
    shutil.copyfile(jar, dest)
PY
(cd "$out/lib" && sha256sum *.jar) > "$out/jars.sha256"
db=
worker=
cleanup() {
  if [[ -n "$worker" ]]; then "$docker" stop -t 2 "$worker" >/dev/null || true; fi
  if [[ -n "$db" ]]; then "$docker" stop -t 20 "$db" >/dev/null || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
db=$("$docker" run --rm -d --network none --cpuset-cpus "${DB_CPUS:-16-23}" "$image" \
  mongod --replSet rs0 --port 27018 --bind_ip 127.0.0.1 --wiredTigerCacheSizeGB 2 | tr -d '\r')
worker=$("$docker" run --rm -d --network "container:$db" --cpuset-cpus "${JVM_CPUS:-0-15}" \
  --entrypoint /bin/sleep "$tools" infinity | tr -d '\r')
run() { "$docker" exec "$worker" "$@"; }
tar -C "$jdk" -cf - . | "$docker" cp - "$worker:/opt/"
tar -C "$out" -cf - lib | "$docker" cp - "$worker:/opt/"
mongosh() { "$docker" exec "$db" mongosh --quiet --port 27018 --eval "$1"; }
for _ in $(seq 30); do
  mongosh 'db.runCommand({ ping: 1 }).ok' >/dev/null 2>&1 && break
  sleep 1
done
mongosh 'rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "127.0.0.1:27018" }] }).ok' >/dev/null
for _ in $(seq 60); do
  [[ $(mongosh 'db.hello().isWritablePrimary' | tr -d '\r') == true ]] && break
  sleep 1
done
test "$(mongosh 'db.hello().isWritablePrimary' | tr -d '\r')" = true
mongosh 'db.version()' > "$out/mongo.txt"
run sh -c 'grep Cpus_allowed_list /proc/self/status; cat /proc/net/dev' > "$out/network.txt"
test "$("$docker" inspect --format '{{.HostConfig.NetworkMode}}' "$db" | tr -d '\r')" = none
jvm=(-t 1 -foe true -jvmArgs '-Xms1g -Xmx1g -XX:+UseG1GC -XX:ActiveProcessorCount=16')
short=(-f 3 -wi 3 -w 1s -i 5 -r 1s -prof gc)
long=(-f 3 -wi 5 -w 2s -i 5 -r 2s -prof gc)
pickup=(-f 3 -wi 5 -i 30)
drain=(-f 2 -wi 3 -i 10)
two=(-f 1 -wi 1 -i 5)
if [[ ${SMOKE:-0} == 1 ]]; then
  jvm=(-t 1 -foe true)
  short=(-f 1 -wi 1 -w 500ms -i 1 -r 500ms -prof gc)
  long=("${short[@]}")
  pickup=(-f 1 -wi 1 -i 3)
  drain=(-f 1 -wi 0 -i 1)
  two=("${drain[@]}")
fi
measure() {
  local name=$1 pattern=$2
  shift 2
  echo "$(date -u +%FT%TZ) $name"
  run /opt/bin/java -cp '/opt/lib/*' org.openjdk.jmh.Main "${jvm[@]}" "$@" -rf json -rff "/tmp/$name.json" "$pattern" \
    > "$out/$name.log" 2>&1 || { tail -40 "$out/$name.log"; exit 1; }
  run cat "/tmp/$name.json" > "$out/$name.json"
  python3 -c 'import json,sys; rows=json.load(open(sys.argv[1])); assert rows; print(len(rows), "results")' "$out/$name.json"
}
if [[ ${SMOKE:-0} == 1 && -z ${SUITES:-} ]]; then
  measure smoke "${ONLY:-PayloadCodecBenchmark[.]|EnqueueBenchmark[.]enqueueOne$}" "${short[@]}"
  exit
fi
for suite in ${SUITES:-PayloadCodec Enqueue Transaction Pickup Drain TwoErrands}; do
  case $suite in
    PayloadCodec) timing=("${short[@]}") ;;
    Enqueue | Transaction) timing=("${long[@]}") ;;
    Pickup) timing=("${pickup[@]}") ;;
    Drain) timing=("${drain[@]}") ;;
    TwoErrands) timing=("${two[@]}") ;;
    *) echo "Unknown suite $suite"; exit 1 ;;
  esac
  read -r -a params <<< "${PARAMS:-}"
  measure "$suite" "^errand4s[.]benchmarks[.]${suite}Benchmark[.]${ONLY:-}" "${timing[@]}" "${params[@]}"
done
