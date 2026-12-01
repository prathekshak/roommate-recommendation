#!/usr/bin/env python3
"""Compare single-node and three-node write latency using real processes."""
import json, os, subprocess, sys, tempfile, time, urllib.request
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def request(url, body=None):
    if body is None: req = urllib.request.Request(url)
    else: req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=3) as response: return json.load(response)

def wait(url):
    deadline = time.time() + 15
    while time.time() < deadline:
        try: return request(url)
        except Exception: time.sleep(.2)
    raise RuntimeError("timed out waiting for " + url)

def measure(base, count=10):
    samples = []
    for i in range(count):
        started = time.perf_counter(); request(base + "/listings", {"title": "Benchmark %s" % i, "location": "San Jose", "monthly_rent": 1000 + i}); samples.append((time.perf_counter() - started) * 1000)
    samples.sort()
    return {"requests": count, "p50_ms": round(samples[count // 2], 3), "p95_ms": round(samples[min(count - 1, int(.95 * (count - 1)))], 3), "throughput_per_second": round(count / (sum(samples) / 1000), 2)}

def wait_for_leader(ports):
    deadline = time.time() + 15
    while time.time() < deadline:
        for port in ports:
            try:
                if request("http://127.0.0.1:%s/raft/status" % port).get("role") == "leader": return port
            except Exception: pass
        time.sleep(.2)
    raise RuntimeError("leader did not converge")

def main():
    specs = {"single": {"A": 8351}, "replicated": {"A": 8352, "B": 8353, "C": 8354}}
    with tempfile.TemporaryDirectory(prefix="cs249-baseline-") as tmp:
        processes = []
        try:
            for label, ports in specs.items():
                config = {"auth": {"enabled": False}, "nodes": {sid: {"host": "127.0.0.1", "port": port, "priority": i + 1} for i, (sid, port) in enumerate(ports.items())}}
                config_path = os.path.join(tmp, label + ".json"); json.dump(config, open(config_path, "w"))
                for sid, port in ports.items():
                    log = open(os.path.join(tmp, label + sid + ".log"), "w")
                    child_env = dict(os.environ); child_env.pop("HOUSING_API_KEY", None)
                    processes.append(subprocess.Popen([sys.executable, os.path.join(ROOT, "ds", "service.py"), "--node", sid, "--config", config_path, "--db", os.path.join(tmp, label + sid + ".db")], stdout=log, stderr=log, env=child_env))
                for port in ports.values(): wait("http://127.0.0.1:%s/raft/status" % port)
            single_leader = wait_for_leader(list(specs["single"].values()))
            leader = wait_for_leader(list(specs["replicated"].values()))
            result = {"single_node": measure("http://127.0.0.1:%s" % single_leader), "three_node_raft": measure("http://127.0.0.1:%s" % leader)}
            os.makedirs(os.path.join(ROOT, "results"), exist_ok=True); json.dump(result, open(os.path.join(ROOT, "results", "baseline_metrics.json"), "w"), indent=2); print(json.dumps(result, indent=2))
        finally:
            for process in processes:
                if process.poll() is None: process.terminate()
            for process in processes:
                try: process.wait(timeout=3)
                except Exception: process.kill()

if __name__ == "__main__": main()
