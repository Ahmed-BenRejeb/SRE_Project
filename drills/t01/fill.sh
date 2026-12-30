#!/usr/bin/env bash
# T01: beam fills against the tier0-load copy. Same script for "before" and "after", so the two
# runs are the same experiment. Two sims (separate event_id ranges) because one sim tops out at
# ~47k events/s and the burst is 3 x 16k = 48k/s. A sampler logs the system every 5 s.
#
#   drills/t01/fill.sh FILLS PERIOD_S BURST_S BURST_PER_SIM BASE_PER_SIM WORKERS OUTDIR
#   e.g. drills/t01/fill.sh 2 240 90 24000 1000 2048 /tmp/t01-before
#   D2_ARGS="-retries 20" START_A=40000000 START_B=50000000 drills/t01/fill.sh ...   (extra d2 flags; fresh id ranges per run)
set -euo pipefail
FILLS=$1 PERIOD=$2 BURST_S=$3 BURST=$4 BASE=$5 WORKERS=$6 OUT=$7
mkdir -p "$OUT"
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
N=$(kubectl --context k3d-dev get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
LIMIT=$(python3 -c "print(int($FILLS*(($PERIOD-$BURST_S)*$BASE + $BURST_S*$BURST)))")
(cd "$ROOT/drills/d2" && go build -o bin/d2 .)
echo "fills=$FILLS period=${PERIOD}s burst=${BURST_S}s at 2x$BURST/s, base 2x$BASE/s, $LIMIT events per sim, ingest http://$N:31090" | tee "$OUT/setup.txt"

sample() {   # every 5 s: time, ingest restarts + memory, accepted, trigger position, lag
  echo "t_s restarts mem accepted trigger_msgs lag" > "$OUT/samples.txt"
  local t0=$(date +%s)
  while true; do
    local pod=$(kubectl --context k3d-dev -n tier0-load get pod -l app=ingest -o jsonpath='{.items[0].metadata.name} {.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null)
    local mem=$(kubectl --context k3d-dev -n tier0-load top pod ${pod% *} --no-headers 2>/dev/null | awk '{print $3}')
    local acc=$(curl -s -m2 http://$N:31090/stats | python3 -c "import json,sys; print(json.load(sys.stdin)['accepted'])" 2>/dev/null || echo NA)
    local trg=$(curl -s -m2 http://$N:31092/stats | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['messages'])" 2>/dev/null || echo NA)
    local hw=$(curl -s -m2 http://$N:30644/public_metrics | awk '/^redpanda_kafka_max_offset\{.*redpanda_topic="raw-events-load"/ {s+=$2} END {print s+0}')
    echo "$(( $(date +%s) - t0 )) ${pod#* } ${mem:-NA} $acc $trg $(( ${hw:-0} - ${trg/NA/0} ))" >> "$OUT/samples.txt"
    sleep 5
  done
}
sample & SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null' EXIT

run_sim() {  # $1 = first event_id, $2 = name
  (cd "$ROOT/detector-sim" && VIRTUAL_ENV= .venv/bin/python sim.py --fill $BASE,$BURST,$BURST_S,$PERIOD --start $1 --limit $LIMIT 2> "$OUT/sim-$2.log") \
    | "$ROOT/drills/d2/bin/d2" -workers $WORKERS -queue 200000 ${D2_ARGS:-} -url http://$N:31090/events 2> "$OUT/d2-$2.log"
}
run_sim ${START_A:-0} a & A=$!
run_sim ${START_B:-30000000} b & B=$!
wait $A $B
echo "senders done at $(date +%T); waiting for the trigger to drain" | tee -a "$OUT/setup.txt"
for i in $(seq 1 120); do   # up to 10 min
  l=$(tail -1 "$OUT/samples.txt" | awk '{print $6}'); [ "$l" = "0" ] && break; sleep 5
done
tail -1 "$OUT/d2-a.log"; tail -1 "$OUT/d2-b.log"
echo "limit=$LIMIT"
