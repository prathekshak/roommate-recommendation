#!/usr/bin/env python3
"""Run the proposal's reproducible core and stretch-goal checks."""
import json, os, sys, tempfile, time
from concurrent.futures import ThreadPoolExecutor
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, os.path.join(ROOT, "ml")); sys.path.insert(0, os.path.join(ROOT, "ds"))
from recommender import rank_listings, recommend
from preprocess import clean
from service import Node

def main():
    raw = os.path.join(ROOT, "ml", "data", "raw", "roommate_dataset.csv")
    processed = os.path.join(ROOT, "ml", "data", "processed")
    clean(raw, os.path.join(processed, "roommate_clean.csv"), os.path.join(processed, "roommate_clean.json"), os.path.join(processed, "summary.json"))
    rows = json.load(open(os.path.join(processed, "roommate_clean.json"), encoding="utf-8")); profile = rows[0]
    with tempfile.TemporaryDirectory() as tmp:
        cfg = {"nodes": {"A": {"priority": 1}, "B": {"priority": 2}, "C": {"priority": 3}}}
        a = Node("A", cfg, os.path.join(tmp, "a.db"), os.path.join(tmp, "missing.csv")); b = Node("B", cfg, os.path.join(tmp, "b.db"), os.path.join(tmp, "missing.csv"))
        event = a._event("listing.created", {"listing_id": "evaluation-listing", "location": "Kathmandu"}, version=1, propagate=False); replicated = b.receive(event) and b.receive(event) is False
        a._event("subscription.created", {"user_id": "u", "event_kind": "recommendation.generated"}, propagate=False)
        notification_started = time.perf_counter(); notification_event = a._event("notification.sent", {"user_id": "u", "event_kind": "recommendation.generated"}, propagate=False); notification_latency_ms = (time.perf_counter() - notification_started) * 1000
        notification_delivered = a.notifications[-1]["delivery_status"] == "delivered"
        duplicate_ignored = a.receive(notification_event) is False and len(a.notifications) == 1
        listing_matches = rank_listings({"user_id": "u", "location": "Kathmandu", "budget_min": 9000, "budget_max": 12000, "amenities": ["wifi"]}, [{"listing_id": "L-rank", "title": "Near campus", "location": "Kathmandu", "monthly_rent": 10000, "amenities": ["wifi"], "status": "available"}], 1)
        a._event("listing.created", {"listing_id": "reserved", "location": "Kathmandu"}, propagate=False)
        a._event("reservation.requested", {"reservation_id": "r2", "listing_id": "reserved", "user_id": "u2"}, version=20, origin="B", propagate=False)
        a._event("reservation.requested", {"reservation_id": "r1", "listing_id": "reserved", "user_id": "u1"}, version=10, origin="A", propagate=False)
        reservation_conflict_resolved = a.reservations["reserved"]["user_id"] == "u1"
        with ThreadPoolExecutor(max_workers=10) as pool:
            list(pool.map(lambda _: a.batcher.submit(profile, rows, 5), range(10)))
        failure_started = time.perf_counter()
        for _ in range(3): a.mark_peer_failure("C")
        failure_detection_seconds = time.perf_counter() - failure_started
        consistency_check = b.listings.get("evaluation-listing") == a.listings.get("evaluation-listing")
        result = {"profiles": len(rows), "batcher": a.batcher.metrics, "event_replicated_and_deduplicated": replicated and "evaluation-listing" in b.listings, "notification_delivered": notification_delivered, "notification_delivery_rate": 1.0 if notification_delivered else 0.0, "notification_latency_ms": round(notification_latency_ms, 3), "duplicate_recommendation_event_ignored": duplicate_ignored, "duplicate_event_rate": 0.0 if duplicate_ignored else 1.0, "listing_ranking": bool(listing_matches and listing_matches[0]["listing_id"] == "L-rank"), "reservation_conflict_resolved": reservation_conflict_resolved, "failure_alerts": len(a.failure_alerts), "failure_detection_seconds_in_memory": round(failure_detection_seconds, 6), "failure_detection_upper_bound_seconds": 6, "leader_after_C_failure": a.leader(), "consistency_check": consistency_check, "core_passed": all([len(rows) == 10000, replicated, notification_delivered, duplicate_ignored, listing_matches, reservation_conflict_resolved, consistency_check])}
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    json.dump(result, open(os.path.join(ROOT, "results", "evaluation_summary.json"), "w"), indent=2)
    print(json.dumps(result, indent=2))
    if not result["core_passed"]: raise SystemExit(1)

if __name__ == "__main__": main()
