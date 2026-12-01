#!/usr/bin/env python3
"""Measure recommendation latency under concurrent client load."""
import concurrent.futures, json, os, statistics, sys, time
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "ml"))
from recommender import recommend


def main():
    with open(os.path.join(ROOT, "ml", "data", "processed", "roommate_clean.json"), encoding="utf-8") as fh:
        rows = json.load(fh)
    profile, candidates = rows[0], rows[:1000]
    result = []
    for clients in (1, 2, 4, 8, 16):
        started = time.perf_counter()
        def request(_):
            one = time.perf_counter(); recommend(profile, candidates, 10); return (time.perf_counter() - one) * 1000
        with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
            samples = list(pool.map(request, range(clients * 10)))
        elapsed = time.perf_counter() - started
        result.append({"concurrent_clients": clients, "requests": len(samples), "p50_ms": round(statistics.median(samples), 3), "p95_ms": round(sorted(samples)[int(.95 * (len(samples) - 1))], 3), "throughput_per_second": round(len(samples) / elapsed, 2)})
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    with open(os.path.join(ROOT, "results", "concurrent_metrics.json"), "w", encoding="utf-8") as fh:
        json.dump({"candidate_count": len(candidates), "measurements": result}, fh, indent=2)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
