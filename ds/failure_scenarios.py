#!/usr/bin/env python3
"""Run three reproducible process-level failure scenarios for the demo."""
import json, os, subprocess, sys, tempfile, time, urllib.request
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def get(url):
    with urllib.request.urlopen(url, timeout=1) as response: return json.load(response)

def post(url, body):
    request = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=2) as response: return json.load(response)

def wait_for_port(port, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try: return get("http://127.0.0.1:%s/raft/status" % port)
        except Exception: time.sleep(.2)
    raise RuntimeError("node did not start: %s" % port)

def find_leader(ports, excluded=()):
    for sid, port in ports.items():
        if sid in excluded: continue
        try:
            if get("http://127.0.0.1:%s/raft/status" % port).get("role") == "leader": return sid
        except Exception: pass
    return None

def main():
    ports = {"A": 8361, "B": 8362, "C": 8363}
    with tempfile.TemporaryDirectory(prefix="cs249-failures-") as tmp:
        config = {"auth": {"enabled": False}, "nodes": {sid: {"host": "127.0.0.1", "port": port, "priority": i + 1} for i, (sid, port) in enumerate(ports.items())}}
        config_path = os.path.join(tmp, "config.json")
        with open(config_path, "w") as fh: json.dump(config, fh)
        processes, logs = {}, {}
        result = {"scenarios": {}}
        try:
            def start(sid):
                logs[sid] = open(os.path.join(tmp, sid + ".log"), "a")
                child_env = dict(os.environ); child_env.pop("HOUSING_API_KEY", None)
                processes[sid] = subprocess.Popen([sys.executable, os.path.join(ROOT, "ds", "service.py"), "--node", sid, "--config", config_path, "--db", os.path.join(tmp, sid + ".db")], stdout=logs[sid], stderr=logs[sid], env=child_env)
            for sid in ports:
                start(sid)
                time.sleep(.5)
            for port in ports.values():
                try:
                    wait_for_port(port)
                except Exception:
                    for sid, process in processes.items():
                        print("---", sid, "exit", process.poll(), "---")
                        try: print(open(os.path.join(tmp, sid + ".log")).read())
                        except Exception: pass
                    raise
            deadline = time.time() + 25
            leader = None
            while time.time() < deadline and not leader:
                leader = find_leader(ports)
                if not leader: time.sleep(.2)
            if not leader:
                for sid in ports:
                    try: print("---", sid, "---\n" + open(os.path.join(tmp, sid + ".log")).read())
                    except Exception: pass
                for sid, port in ports.items():
                    try: print("status", sid, get("http://127.0.0.1:%s/raft/status" % port))
                    except Exception as exc: print("status", sid, repr(exc))
                raise RuntimeError("initial election failed")
            listing = post("http://127.0.0.1:%s/listings" % ports[leader], {"title": "Failure scenario listing", "location": "Kathmandu", "monthly_rent": 9000})
            listing_id = listing["listing_id"]

            # 1. Crash the leader and verify a majority elects a replacement.
            processes[leader].terminate(); processes[leader].wait(timeout=3)
            started = time.time(); replacement = None
            while time.time() - started < 20 and not replacement:
                replacement = find_leader(ports, excluded=(leader,))
                if not replacement: time.sleep(.2)
            result["scenarios"]["leader_crash"] = {"initial_leader": leader, "replacement_leader": replacement, "recovered_seconds": round(time.time() - started, 3), "passed": bool(replacement)}
            if not replacement:
                raise RuntimeError("replacement election did not converge")

            # 2. Restart the crashed follower and verify replicated state returns.
            start(leader); wait_for_port(ports[leader]); synced = False
            deadline = time.time() + 8
            while time.time() < deadline:
                try:
                    synced = any(item.get("listing_id") == listing_id for item in get("http://127.0.0.1:%s/listings" % ports[leader]))
                    if synced: break
                except Exception: pass
                time.sleep(.2)
            result["scenarios"]["follower_recovery"] = {"restarted_node": leader, "committed_state_restored": synced, "passed": synced}

            # 3. Keep a follower unreachable during a new write, then verify catch-up.
            lagging = next(sid for sid in ports if sid not in (leader, replacement))
            processes[lagging].terminate(); processes[lagging].wait(timeout=3)
            catchup_listing = post("http://127.0.0.1:%s/listings" % ports[replacement], {"title": "Replica catch-up listing", "location": "San Jose", "monthly_rent": 1100})
            catchup_id = catchup_listing["listing_id"]
            start(lagging); wait_for_port(ports[lagging]); caught_up = False
            deadline = time.time() + 8
            while time.time() < deadline:
                try:
                    caught_up = any(item.get("listing_id") == catchup_id for item in get("http://127.0.0.1:%s/listings" % ports[lagging]))
                    if caught_up: break
                except Exception: pass
                time.sleep(.2)
            result["scenarios"]["replica_catchup"] = {"unreachable_node": lagging, "committed_while_unreachable": True, "caught_up_after_restart": caught_up, "passed": caught_up}

            # 4. Remove two nodes; the remaining node must not accept a leader election.
            processes[replacement].terminate(); processes[lagging].terminate()
            processes[replacement].wait(timeout=3); processes[lagging].wait(timeout=3)
            time.sleep(4)
            lone_status = get("http://127.0.0.1:%s/raft/status" % ports[leader])
            no_leader_without_quorum = lone_status.get("role") != "leader"
            result["scenarios"]["majority_loss"] = {"surviving_node": leader, "role": lone_status.get("role"), "writes_should_stop": True, "no_leader_without_quorum": no_leader_without_quorum, "passed": no_leader_without_quorum}
            result["passed"] = all(x["passed"] for x in result["scenarios"].values())
            os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
            with open(os.path.join(ROOT, "results", "failure_scenarios.json"), "w") as fh: json.dump(result, fh, indent=2)
            print(json.dumps(result, indent=2))
            if not result["passed"]: raise SystemExit(1)
        finally:
            for process in processes.values():
                if process.poll() is None: process.terminate()
            for process in processes.values():
                try: process.wait(timeout=3)
                except Exception: process.kill()
            for log in logs.values(): log.close()

if __name__ == "__main__": main()
