#!/usr/bin/env bash
# Integration tests for terradb.
# Run from the repo root:  bash tests/run_tests.sh
# Or via make:             make test
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$SCRIPT_DIR/.."
# Nodes write to ./data, so run them away from any real data in the repo.
WORK_DIR="$(mktemp -d)" && [[ -n "$WORK_DIR" ]] || exit 1
cd "$WORK_DIR" || exit 1
TERRADB="$ROOT/terradb"
CLI="$ROOT/cli"
CLIENT="$ROOT/client"
DATA_DIR="$WORK_DIR/data"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
NC='\033[0m'

PASS=0
FAIL=0
CLUSTER_PIDS=()

# ── Assertions ───────────────────────────────────────────────

pass() { printf "${GREEN}✓ PASS${NC}  %s\n" "$1"; PASS=$((PASS+1)); }
fail() {
    printf "${RED}✗ FAIL${NC}  %s\n" "$1"
    [[ -n "${2:-}" ]] && printf "         expected: %s\n         got:      %s\n" "$2" "${3:-}"
    FAIL=$((FAIL+1))
}

check_eq() {   # check_eq "name" "expected" "actual"
    if [[ "$2" == "$3" ]]; then pass "$1"; else fail "$1" "$2" "$3"; fi
}

check_exit() {  # check_exit "name" expected_code cmd [args...]
    local name="$1" want="$2"; shift 2
    local got=0; "$@" >/dev/null 2>&1 || got=$?
    if [[ $got -eq $want ]]; then pass "$name"; else fail "$name" "exit $want" "exit $got"; fi
}

info() { printf "${YELLOW}  ▶ %s${NC}\n" "$*"; }

# ── Cluster control ──────────────────────────────────────────

start_cluster() {
    local total=$1
    CLUSTER_PIDS=()
    mkdir -p "$DATA_DIR"
    rm -f "$DATA_DIR"/*.wal "$DATA_DIR"/*.state
    for i in $(seq 0 $((total-1))); do
        "$TERRADB" $i $total > "/tmp/tdb_node${i}.log" 2>&1 &
        CLUSTER_PIDS+=($!)
    done
}

stop_cluster() {
    local pid
    for pid in "${CLUSTER_PIDS[@]:-}"; do
        [[ "${pid:-0}" -gt 0 ]] && kill "$pid" 2>/dev/null || true
    done
    sleep 0.3
    CLUSTER_PIDS=()
}

kill_node() {   # kill_node <node_id>
    local id=$1 pid="${CLUSTER_PIDS[$1]:-0}"
    [[ $pid -gt 0 ]] && kill "$pid" 2>/dev/null || true
    CLUSTER_PIDS[$id]=0
}

restart_node() {   # restart_node <node_id> <total>
    local id=$1 total=$2
    "$TERRADB" $id $total >> "/tmp/tdb_node${id}.log" 2>&1 &
    CLUSTER_PIDS[$id]=$!
}

# Try to write a probe key; return the port that accepted it (the leader).
# Retries for up to $2 seconds (default 5).
wait_for_leader() {
    local total=$1 deadline=$((SECONDS + ${2:-5}))
    while [[ $SECONDS -lt $deadline ]]; do
        for i in $(seq 0 $((total-1))); do
            local port=$((8080+i))
            if "$CLI" $port put __probe__ __val__ >/dev/null 2>&1; then
                "$CLI" $port del __probe__ >/dev/null 2>&1 || true
                echo $port; return 0
            fi
        done
        sleep 0.2
    done
    echo -1; return 1
}

# ── cli helpers ───────────────────────────────────────────────

cli_get() { "$CLI" "$1" get "$2" 2>/dev/null; }
cli_put() { "$CLI" "$1" put "$2" "$3" 2>/dev/null; }
cli_del() { "$CLI" "$1" del "$2" 2>/dev/null; }

# ── Tests ────────────────────────────────────────────────────

test_single_node_basic() {
    printf "\n${BOLD}── single-node: basic GET / PUT / DEL ──${NC}\n"

    start_cluster 1
    local lport; lport=$(wait_for_leader 1)
    if [[ $lport -eq -1 ]]; then fail "single-node: leader elected"; stop_cluster; return; fi

    check_exit "single-node: PUT"                 0 "$CLI" $lport put mykey myval
    check_eq   "single-node: GET after PUT"       "myval" "$(cli_get $lport mykey)"
    check_exit "single-node: overwrite PUT"       0 "$CLI" $lport put mykey updated
    check_eq   "single-node: GET after overwrite" "updated" "$(cli_get $lport mykey)"
    check_exit "single-node: DEL"                 0 "$CLI" $lport del mykey
    check_exit "single-node: GET after DEL"       1 "$CLI" $lport get mykey
    check_exit "single-node: DEL missing key"     1 "$CLI" $lport del mykey

    stop_cluster
}

test_leader_election() {
    printf "\n${BOLD}── 3-node: leader election ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)

    if [[ $lport -eq -1 ]]; then
        fail "3-node: leader elected within 5 s"
        stop_cluster; return
    fi
    pass "3-node: leader elected (port $lport)"

    # Exactly one node should accept writes.
    local leader_count=0
    for i in 0 1 2; do
        local port=$((8080+i))
        if "$CLI" $port put __probe__ __val__ >/dev/null 2>&1; then
            "$CLI" $port del __probe__ >/dev/null 2>&1 || true
            leader_count=$((leader_count+1))
        fi
    done
    check_eq "3-node: exactly one leader" "1" "$leader_count"

    stop_cluster
}

test_write_replication() {
    printf "\n${BOLD}── 3-node: writes replicated to all followers ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "replication: leader elected"; stop_cluster; return; fi

    cli_put $lport k1 v1 >/dev/null
    cli_put $lport k2 v2 >/dev/null
    sleep 0.3

    for i in 0 1 2; do
        local port=$((8080+i))
        check_eq "replication: node $i has k1" "v1" "$(cli_get $port k1)"
        check_eq "replication: node $i has k2" "v2" "$(cli_get $port k2)"
    done

    stop_cluster
}

test_follower_write_rejection() {
    printf "\n${BOLD}── 3-node: followers reject writes ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "follower-reject: leader elected"; stop_cluster; return; fi

    # Pick any follower port.
    for i in 0 1 2; do
        local port=$((8080+i))
        if [[ $port -ne $lport ]]; then
            check_exit "follower-reject: PUT returns exit 2" 2 "$CLI" $port put somekey val
            # GET is served locally (stale reads are allowed), so it returns 0 or 1,
            # never exit 2.
            local get_exit=0; "$CLI" $port get somekey >/dev/null 2>&1 || get_exit=$?
            if [[ $get_exit -ne 2 ]]; then
                pass "follower-reject: GET not rejected (stale reads allowed)"
            else
                fail "follower-reject: GET not rejected (stale reads allowed)"
            fi
            break
        fi
    done

    stop_cluster
}

test_delete_replication() {
    printf "\n${BOLD}── 3-node: delete replicated to all nodes ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "delete: leader elected"; stop_cluster; return; fi

    cli_put $lport delkey delval >/dev/null
    sleep 0.2
    cli_del $lport delkey >/dev/null
    sleep 0.3

    for i in 0 1 2; do
        local port=$((8080+i))
        check_exit "delete: node $i key gone" 1 "$CLI" $port get delkey
    done

    stop_cluster
}

test_leader_failover() {
    printf "\n${BOLD}── 3-node: leader failover ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "failover: initial leader elected"; stop_cluster; return; fi

    cli_put $lport pre "before" >/dev/null
    sleep 0.3

    local leader_id=$(( lport - 8080 ))
    info "killing leader node $leader_id (port $lport)"
    kill_node $leader_id
    sleep 0.5

    local new_lport; new_lport=$(wait_for_leader 3 5)
    if [[ $new_lport -eq -1 ]]; then
        fail "failover: new leader elected after original died"
        stop_cluster; return
    fi
    if [[ $new_lport -eq $lport ]]; then
        fail "failover: new leader is different node"
        stop_cluster; return
    fi
    pass "failover: new leader on port $new_lport (was $lport)"

    check_eq   "failover: pre-failover data intact"    "before" "$(cli_get $new_lport pre)"
    check_exit "failover: write to new leader"         0 "$CLI" $new_lport put post "after"
    sleep 0.3
    check_eq   "failover: post-failover data readable" "after"  "$(cli_get $new_lport post)"

    stop_cluster
}

test_node_rejoin_catchup() {
    printf "\n${BOLD}── 3-node: killed follower catches up after rejoin ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "rejoin: leader elected"; stop_cluster; return; fi

    # Pick a follower to kill.
    local fid=-1
    for i in 0 1 2; do
        [[ $((8080+i)) -ne $lport ]] && { fid=$i; break; }
    done
    info "killing follower node $fid"
    kill_node $fid
    sleep 0.2

    # Write while follower is down (cluster can still commit with 2/3 nodes).
    cli_put $lport r1 rv1 >/dev/null
    cli_put $lport r2 rv2 >/dev/null
    cli_put $lport r3 rv3 >/dev/null
    sleep 0.2

    info "restarting follower node $fid"
    restart_node $fid 3
    sleep 1.5  # wait for catch-up via heartbeat AppendEntries

    local rejoin_port=$((8080+fid))
    check_eq "rejoin: r1 on rejoin node" "rv1" "$(cli_get $rejoin_port r1)"
    check_eq "rejoin: r2 on rejoin node" "rv2" "$(cli_get $rejoin_port r2)"
    check_eq "rejoin: r3 on rejoin node" "rv3" "$(cli_get $rejoin_port r3)"

    stop_cluster
}

test_persistence() {
    printf "\n${BOLD}── 3-node: data survives full cluster restart ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "persistence: leader elected"; stop_cluster; return; fi

    cli_put $lport p1 pval1 >/dev/null
    cli_put $lport p2 pval2 >/dev/null
    sleep 0.3

    info "stopping all nodes (graceful SIGTERM so WAL flushes)"
    local pid
    for pid in "${CLUSTER_PIDS[@]:-}"; do
        [[ "${pid:-0}" -gt 0 ]] && kill -TERM "$pid" 2>/dev/null || true
    done
    sleep 0.8   # let them flush and exit
    CLUSTER_PIDS=()

    info "restarting cluster (WAL files kept)"
    for i in 0 1 2; do
        "$TERRADB" $i 3 >> "/tmp/tdb_node${i}.log" 2>&1 &
        CLUSTER_PIDS+=($!)
    done

    local new_lport; new_lport=$(wait_for_leader 3 6)
    if [[ $new_lport -eq -1 ]]; then
        fail "persistence: leader elected after restart"
        stop_cluster; return
    fi

    check_eq "persistence: p1 survives restart" "pval1" "$(cli_get $new_lport p1)"
    check_eq "persistence: p2 survives restart" "pval2" "$(cli_get $new_lport p2)"

    stop_cluster
}

test_multiple_sequential_writes() {
    printf "\n${BOLD}── 3-node: 10 sequential writes replicated to all nodes ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "multi-write: leader elected"; stop_cluster; return; fi

    for i in $(seq 1 10); do
        cli_put $lport "mkey$i" "mval$i" >/dev/null
    done
    sleep 0.5

    local all_ok=true
    for i in $(seq 1 10); do
        for node in 0 1 2; do
            local port=$((8080+node))
            local got; got=$(cli_get $port "mkey$i")
            if [[ "$got" != "mval$i" ]]; then
                fail "multi-write: node $node mkey$i (expected mval$i got '$got')"
                all_ok=false
            fi
        done
    done
    $all_ok && pass "multi-write: all 10 keys on all 3 nodes"

    stop_cluster
}

test_linearizable_read_from_follower() {
    printf "\n${BOLD}── 3-node: linearizable read from follower (read index) ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "linread: leader elected"; stop_cluster; return; fi

    # Write through the leader.
    cli_put $lport linkey linval >/dev/null
    sleep 0.3

    # Pick a follower port.
    local fport=-1
    for i in 0 1 2; do
        local port=$((8080+i))
        [[ $port -ne $lport ]] && { fport=$port; break; }
    done
    info "leader=$lport  follower=$fport"

    # Linearizable GET from the follower — must see committed value.
    local got; got=$("$CLIENT" $fport get linkey 2>/dev/null)
    check_eq "linread: committed value visible via follower read index" "linval" "$got"

    # Stale GET from the same follower should also work (data already applied).
    local got2; got2=$("$CLIENT" $fport get linkey --stale 2>/dev/null)
    check_eq "linread: stale GET from follower also returns value" "linval" "$got2"

    stop_cluster
}

test_client_auto_redirect() {
    printf "\n${BOLD}── 3-node: smart client auto-redirects writes to leader ──${NC}\n"

    start_cluster 3
    local lport; lport=$(wait_for_leader 3)
    if [[ $lport -eq -1 ]]; then fail "redirect: leader elected"; stop_cluster; return; fi

    # Pick a follower port.
    local fport=-1
    for i in 0 1 2; do
        local port=$((8080+i))
        [[ $port -ne $lport ]] && { fport=$port; break; }
    done
    info "leader=$lport  follower=$fport (sending writes to follower)"

    # PUT to follower — smart client should follow the leader hint and retry.
    check_exit "redirect: PUT to follower succeeds via auto-redirect" 0 \
        "$CLIENT" $fport put rkey rval
    sleep 0.3

    check_eq "redirect: value readable from leader after redirect" \
        "rval" "$(cli_get $lport rkey)"

    # DEL to follower — same redirect path.
    check_exit "redirect: DEL to follower succeeds via auto-redirect" 0 \
        "$CLIENT" $fport del rkey
    sleep 0.3

    check_exit "redirect: key gone after redirected DEL" 1 "$CLI" $lport get rkey

    stop_cluster
}

# ── Main ─────────────────────────────────────────────────────

cleanup() { stop_cluster 2>/dev/null || true; rm -rf -- "${WORK_DIR:?}"; }
trap cleanup EXIT

if [[ ! -x "$TERRADB" || ! -x "$CLI" || ! -x "$CLIENT" ]]; then
    echo "Binaries not found — run: make"
    exit 1
fi

printf "${BOLD}terradb integration tests${NC}\n"
printf "=================================\n"

test_single_node_basic
test_leader_election
test_write_replication
test_follower_write_rejection
test_delete_replication
test_leader_failover
test_node_rejoin_catchup
test_persistence
test_multiple_sequential_writes
test_linearizable_read_from_follower
test_client_auto_redirect

printf "\n=================================\n"
printf "${BOLD}Results:${NC} ${GREEN}%d passed${NC}  ${RED}%d failed${NC}\n" $PASS $FAIL
printf "\n"

[[ $FAIL -eq 0 ]]
