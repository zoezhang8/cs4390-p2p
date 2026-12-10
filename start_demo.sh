#!/bin/bash
# start_demo.sh - final demo starter script (CS4390 P2P project).
#
# Timeline (times from demo.cfg):
#   t = 0          tracker + peer1 (seeds the small file) + peer2 (seeds the large file)
#   t = WAVE1_AT   peers 3-8 start: REQ LIST, then GET + download both files
#   t = WAVE2_AT   peers 9-13 start the same way
#   then           peer1 and peer2 are stopped once peers 3-8 hold both files
#                  (with an 80+ s large file this is after WAVE2_AT: stopping the only
#                  full copies earlier would leave nobody able to finish)
# The script then waits until peers 3-13 have both files, checks every MD5 and stops.
#
# Usage: ./start_demo.sh        (all output is also saved in logs/)

cd "$(dirname "$0")" || exit 1
source ./demo.cfg || { echo "cannot read demo.cfg"; exit 1; }

PIDS=()          # every process we start, so we can stop them all at the end
START=$(date +%s)

log() { echo "[$(date +%H:%M:%S)] [demo t=$(( $(date +%s) - START ))s] $*"; }

cleanup() {
    for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null; done
    wait 2>/dev/null
}
trap cleanup EXIT
trap 'log "interrupted"; exit 1' INT TERM

# --- build -----------------------------------------------------------------
make -f makefile >/dev/null || { echo "build failed"; exit 1; }

# --- fresh state: no tracker files before the server starts (spec) ----------
rm -rf "$TRACKER_FOLDER" logs
mkdir -p logs demo_files
printf "%s\n%s\n%s\n" "$TRACKER_PORT" "$TRACKER_FOLDER" "$DEAD_PEER_TIMEOUT" > sconfig

for i in $(seq 1 13); do
    p=peer$i
    rm -rf "$p/cache" "$p/shared"
    mkdir -p "$p/shared"
    printf "%s\n%s\n%s\n" "$TRACKER_PORT" "$TRACKER_IP" "$UPDATE_INTERVAL" > "$p/clientThreadConfig.cfg"
    printf "%s\n%s\n" "$((PEER_BASE_PORT + i))" "shared" > "$p/serverThreadConfig.cfg"
done

# Test files: made once, then reused so their MD5s stay the same between runs
[ -f "demo_files/$SMALL_FILE" ] || head -c $((SMALL_FILE_KB * 1024)) /dev/urandom > "demo_files/$SMALL_FILE"
[ -f "demo_files/$LARGE_FILE" ] || head -c $((LARGE_FILE_KB * 1024)) /dev/urandom > "demo_files/$LARGE_FILE"
cp "demo_files/$SMALL_FILE" peer1/shared/
cp "demo_files/$LARGE_FILE" peer2/shared/

# --- helpers ----------------------------------------------------------------
# start_proc <name> <folder> <command...>: run in its folder, show output and save it to logs/<name>.log
start_proc() {
    local name=$1 dir=$2; shift 2
    ( cd "$dir" && exec "$@" ) < /dev/null > >(tee "logs/$name.log") 2>&1 &
    PIDS+=($!)
    eval "PID_$name=$!"
}

start_downloader() { start_proc "peer$1" "peer$1" ./peer auto -d "$CHUNK_DELAY_MS"; }

sleep_until() { local now=$(( $(date +%s) - START )); [ "$1" -gt "$now" ] && sleep $(( $1 - now )); }

md5_of() { if command -v md5sum >/dev/null; then md5sum "$1" | cut -d' ' -f1; else md5 -q "$1"; fi; }

want_small=$(md5_of "demo_files/$SMALL_FILE")
want_large=$(md5_of "demo_files/$LARGE_FILE")
complete() {   # complete <peer numbers...>: how many of them hold both files with the right MD5
    local n=0
    for i in "$@"; do
        [ -f "peer$i/cache/$SMALL_FILE.track" ] || [ -f "peer$i/cache/$LARGE_FILE.track" ] && continue
        [ -f "peer$i/shared/$SMALL_FILE" ] && [ -f "peer$i/shared/$LARGE_FILE" ] || continue
        [ "$(md5_of "peer$i/shared/$SMALL_FILE")" = "$want_small" ] || continue
        [ "$(md5_of "peer$i/shared/$LARGE_FILE")" = "$want_large" ] || continue
        n=$((n + 1))
    done
    echo $n
}

# --- t = 0: tracker and the two seeds ---------------------------------------
log "starting tracker and peers 1-2 (small file: $SMALL_FILE, large file: $LARGE_FILE)"
start_proc tracker . ./tracker
sleep 1
start_proc peer1 peer1 ./peer seed "$SMALL_FILE" small_test_file -d "$CHUNK_DELAY_MS"
start_proc peer2 peer2 ./peer seed "$LARGE_FILE" large_test_file -d "$CHUNK_DELAY_MS"

# --- t = WAVE1_AT: peers 3-8 ------------------------------------------------
sleep_until "$WAVE1_AT"
log "starting peers 3-8"
for i in 3 4 5 6 7 8; do start_downloader $i; done

# --- t = WAVE2_AT: peers 9-13 ----------------------------------------------
sleep_until "$WAVE2_AT"
log "starting peers 9-13"
for i in 9 10 11 12 13; do start_downloader $i; done

# --- stop peers 1 and 2 once peers 3-8 have full copies --------------------
while [ "$(( $(date +%s) - START ))" -lt "$SEED_STOP_MAX" ] && [ "$(complete 3 4 5 6 7 8)" -lt 6 ]; do sleep 1; done
log "peers 3-8 have both files ($(complete 3 4 5 6 7 8) of 6); stopping peer1 and peer2"
kill "$PID_peer1" "$PID_peer2" 2>/dev/null
wait "$PID_peer1" "$PID_peer2" 2>/dev/null
sleep 0.5
log "Peer1 terminated"
log "Peer2 terminated"

# --- wait until peers 3-13 have both files, then check them -----------------
while [ "$(( $(date +%s) - START ))" -lt "$DEMO_TIMEOUT" ] && [ "$(complete $(seq 3 13))" -lt 11 ]; do sleep 3; done

echo
log "==================== summary ===================="
for i in $(seq 3 13); do
    s=MISSING; l=MISSING
    [ -f "peer$i/shared/$SMALL_FILE" ] && { [ "$(md5_of "peer$i/shared/$SMALL_FILE")" = "$want_small" ] && s=OK || s=BAD_MD5; }
    [ -f "peer$i/shared/$LARGE_FILE" ] && { [ "$(md5_of "peer$i/shared/$LARGE_FILE")" = "$want_large" ] && l=OK || l=BAD_MD5; }
    printf "  peer%-3s %-12s %-6s %-12s %s\n" "$i" "$SMALL_FILE" "$s" "$LARGE_FILE" "$l"
done
log "$(complete $(seq 3 13)) of 11 downloading peers have both files; logs are in logs/"
