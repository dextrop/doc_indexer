#!/usr/bin/env python3
"""
test_flow.py — End-to-end multi-tenant test

Reads pre-created files from src/scripts/sample_docs/{TenantName}/,
registers 3 tenants, uploads all documents, waits for the worker,
runs searches, and saves results to test_results.json.

Usage:
    python src/scripts/test_flow.py
    python src/scripts/test_flow.py --base-url http://localhost:8080
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

try:
    import requests
except ImportError:
    sys.exit("pip install requests")

BASE_URL       = os.getenv("BASE_URL", "http://localhost:8080")
DOCS_DIR       = Path("src/scripts/sample_docs")
RESULTS_PATH   = Path("src/scripts/test_results.json")
WAIT_FOR_WORKER = 8

# Tags per file (filename → tags)
FILE_TAGS = {
    # TechCorp
    "api_reference.txt":    ["api", "technical", "docs"],
    "product_roadmap.json": ["product", "planning", "2025"],
    "server_metrics.csv":   ["metrics", "performance", "ops"],
    "incident_report.txt":  ["incident", "ops", "p2"],
    "architecture.json":    ["architecture", "technical", "infra"],
    "security_policy.txt":  ["security", "policy", "compliance"],
    "release_notes.txt":    ["release", "changelog"],
    "onboarding_guide.txt": ["hr", "onboarding"],
    "team_roster.csv":      ["hr", "team"],
    "q1_okrs.json":         ["okr", "goals", "q1"],
    # HealthPlus
    "patient_care_guidelines.txt": ["clinical", "guidelines"],
    "drug_inventory.csv":          ["pharmacy", "inventory"],
    "clinical_trial.json":         ["research", "clinical-trial"],
    "staff_schedule.csv":          ["hr", "schedule"],
    "hipaa_compliance.txt":        ["compliance", "hipaa", "audit"],
    "treatment_outcomes.json":     ["outcomes", "quality"],
    "infection_control.txt":       ["protocols", "safety"],
    "equipment_maintenance.csv":   ["equipment", "biomedical"],
    "research_grant.txt":          ["research", "funding"],
    "dispensing_log.csv":          ["pharmacy", "audit"],
    # RetailHub
    "q1_sales_report.txt":      ["sales", "quarterly", "revenue"],
    "product_catalog.json":     ["catalog", "products"],
    "customer_feedback.csv":    ["feedback", "nps"],
    "inventory_status.csv":     ["inventory", "warehouse"],
    "supplier_contracts.txt":   ["legal", "supplier"],
    "marketing_campaign.json":  ["marketing", "campaign"],
    "return_policy.txt":        ["policy", "returns"],
    "logistics_kpis.csv":       ["logistics", "kpi"],
    "store_performance.txt":    ["stores", "performance"],
    "competitor_analysis.json": ["strategy", "market"],
}

TENANTS = [
    {"name": "TechCorp",   "email": f"techcorp_{int(time.time())}@test.com",   "password": "TechPass123!"},
    {"name": "HealthPlus", "email": f"healthplus_{int(time.time())}@test.com", "password": "Health456!"},
    {"name": "RetailHub",  "email": f"retailhub_{int(time.time())}@test.com",  "password": "Retail789!"},
]

MIME = {".txt": "text/plain", ".json": "application/json",
        ".csv": "text/csv",   ".pdf": "application/pdf"}


def register(s, t):
    r = s.post(f"{BASE_URL}/tenant/register",
               json={"name": t["name"], "email": t["email"], "password": t["password"]},
               timeout=15)
    return r.status_code, r.json()

def login(s, t):
    r = s.post(f"{BASE_URL}/tenant/login",
               json={"email": t["email"], "password": t["password"]},
               timeout=15)
    return r.status_code, r.json()

def upload(s, path: Path, tags: list):
    mime = MIME.get(path.suffix, "application/octet-stream")
    with open(path, "rb") as fh:
        r = s.post(f"{BASE_URL}/documents",
                   files={"file": (path.name, fh, mime)},
                   data={"tags": json.dumps(tags)},
                   timeout=30)
    return r.status_code, r.json()

def search(s, query):
    r = s.get(f"{BASE_URL}/search", params={"q": query, "size": 5}, timeout=15)
    return r.status_code, r.json()


def run():
    print(f"\n{'━'*65}")
    print(f"  DocSearch End-to-End Test")
    print(f"  URL     : {BASE_URL}")
    print(f"  Docs    : {DOCS_DIR.resolve()}")
    print(f"  Started : {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')} UTC")
    print(f"{'━'*65}\n")

    results = {"run_at": datetime.utcnow().isoformat(), "base_url": BASE_URL, "tenants": []}

    for tenant in TENANTS:
        print(f"{'─'*65}")
        print(f"  {tenant['name']}  ({tenant['email']})")
        print(f"{'─'*65}")

        t_res = {"name": tenant["name"], "email": tenant["email"],
                 "documents": [], "searches": [], "summary": {}}
        s = requests.Session()

        # Register
        status, data = register(s, tenant)
        icon = "✅" if status in (200, 201) else "❌"
        print(f"  {icon} Register  HTTP {status}")
        if status not in (200, 201):
            print(f"     {data}")
            results["tenants"].append(t_res)
            continue

        # Login
        status, data = login(s, tenant)
        if status != 200:
            print(f"  ❌ Login     HTTP {status}: {data}")
            results["tenants"].append(t_res)
            continue
        s.headers["Authorization"] = f"Bearer {data['data']['token']}"
        print(f"  ✅ Login     HTTP {status}")

        # Upload all files from disk
        tenant_dir = DOCS_DIR / tenant["name"]
        files = sorted(tenant_dir.iterdir())
        print(f"\n  Uploading {len(files)} files from {tenant_dir} ...")

        uploaded = 0
        for path in files:
            tags = FILE_TAGS.get(path.name, [])
            status, data = upload(s, path, tags)
            doc_id = data.get("data", {}).get("doc_id") if status in (200, 202) else None
            ok = status in (200, 202)
            if ok:
                uploaded += 1
            t_res["documents"].append({
                "file": path.name, "status": status,
                "doc_id": doc_id, "size_bytes": path.stat().st_size,
            })
            icon = "✅" if ok else "❌"
            kb = round(path.stat().st_size / 1024, 1)
            print(f"    {icon} {path.name:<38} {status}  {kb:5.1f} KB")

        # Wait for worker
        print(f"\n  ⏳ Waiting {WAIT_FOR_WORKER}s for indexing worker ...")
        time.sleep(WAIT_FOR_WORKER)

        # Search
        queries = ["report", "data", "2025", tenant["name"].lower(), "policy"]
        print(f"\n  Searching ...")
        for q in queries:
            status, data = search(s, q)
            if status == 200:
                hits = data.get("data", {}).get("total", 0)
                tops = [h.get("title", "?") for h in data.get("data", {}).get("hits", [])[:3]]
                t_res["searches"].append({"query": q, "hits": hits, "top": tops})
                print(f"    ✅ '{q:<20}' → {hits} hits   {tops[:2]}")
            else:
                t_res["searches"].append({"query": q, "error": data})
                print(f"    ❌ '{q}' → HTTP {status}")

        t_res["summary"] = {"uploaded": uploaded, "total": len(files)}
        results["tenants"].append(t_res)
        print()

    RESULTS_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(RESULTS_PATH, "w") as f:
        json.dump(results, f, indent=2, default=str)

    print(f"{'━'*65}")
    print("  SUMMARY")
    print(f"{'━'*65}")
    for t in results["tenants"]:
        s = t["summary"]
        print(f"  {t['name']:<15} uploaded={s.get('uploaded',0)}/{s.get('total',0)}")
    print(f"\n  Results → {RESULTS_PATH}\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--base-url", default=BASE_URL)
    args = p.parse_args()
    BASE_URL = args.base_url

    if not DOCS_DIR.exists():
        sys.exit(f"Sample docs not found at {DOCS_DIR}. Unzip sample_docs.zip first.")

    run()
