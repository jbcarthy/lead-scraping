#!/usr/bin/env python3
"""
Apollo -> Airtable Lead Pipeline

Searches Apollo for senior decision-makers at a company and stores
results in an Airtable "Target List" table.

Usage:
    python pipeline.py "Chainlink"
    python pipeline.py              # prompts for company name
"""

import json
import os
import sys
import time

import requests

# ---------------------------------------------------------------------------
# Configuration – loaded from .env file or environment variables
# ---------------------------------------------------------------------------

def load_env(path=".env"):
    """Load key=value pairs from a .env file into os.environ."""
    if not os.path.exists(path):
        return
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())

load_env()

APOLLO_API_KEY = os.environ.get("APOLLO_API_KEY", "")
AIRTABLE_PAT = os.environ.get("AIRTABLE_PAT", "")
AIRTABLE_BASE_ID = os.environ.get("AIRTABLE_BASE_ID", "")
AIRTABLE_TABLE_NAME = "Target List"

TARGET_TITLES = ["CTO", "CEO", "VP Engineering", "Head of Infrastructure"]

APOLLO_SEARCH_URL = "https://api.apollo.io/api/v1/mixed_people/api_search"
APOLLO_ENRICH_URL = "https://api.apollo.io/api/v1/people/match"
AIRTABLE_BASE_URL = f"https://api.airtable.com/v0/{AIRTABLE_BASE_ID}"
AIRTABLE_META_URL = f"https://api.airtable.com/v0/meta/bases/{AIRTABLE_BASE_ID}/tables"

# ---------------------------------------------------------------------------
# Apollo helpers
# ---------------------------------------------------------------------------

def apollo_headers():
    return {
        "Content-Type": "application/json",
        "Cache-Control": "no-cache",
        "x-api-key": APOLLO_API_KEY,
    }


def search_people(company_name):
    """Search Apollo for decision-makers at *company_name*.

    Uses the People API Search endpoint which returns basic person data
    (names may be partially obfuscated, no emails). We use the returned
    IDs to enrich each person in a second step.
    """
    print(f"\nSearching Apollo for decision-makers at '{company_name}'...")

    # Apollo accepts these as query-string arrays or JSON body.
    # Using query params with the array[] notation for titles.
    params = {
        "q_organization_name": company_name,
        "person_titles[]": TARGET_TITLES,
        "per_page": 10,
        "page": 1,
    }

    resp = requests.post(APOLLO_SEARCH_URL, headers=apollo_headers(), params=params)
    if resp.status_code != 200:
        print(f"  Apollo search failed ({resp.status_code}): {resp.text[:300]}")
        return []

    data = resp.json()
    people = data.get("people", [])
    total = data.get("pagination", {}).get("total_entries", len(people))
    print(f"  Found {total} total results, retrieved {len(people)}")
    return people


def enrich_person(person):
    """Enrich a person record via Apollo People Enrichment.

    Tries to match by Apollo person ID first, then falls back to
    first_name + last_name + organization_name.
    """
    person_id = person.get("id")
    first_name = person.get("first_name", "")
    last_name = person.get("last_name", "")
    org = person.get("organization") or {}
    org_name = org.get("name", "")

    label = f"{first_name} {last_name}".strip() or person_id or "unknown"
    print(f"  Enriching {label}...")

    body = {"id": person_id}
    # Include fallback identifiers to improve match quality
    if first_name:
        body["first_name"] = first_name
    if last_name:
        body["last_name"] = last_name
    if org_name:
        body["organization_name"] = org_name

    resp = requests.post(APOLLO_ENRICH_URL, headers=apollo_headers(), json=body)
    if resp.status_code != 200:
        print(f"    Enrichment failed ({resp.status_code}): {resp.text[:200]}")
        return None

    data = resp.json()
    # The response nests the person under "person" or "match"
    enriched = data.get("person") or data.get("match") or {}

    if not enriched:
        print(f"    No enrichment data returned")
        # Fall back to using the search-result data directly
        return {
            "first_name": first_name,
            "last_name": last_name,
            "name": f"{first_name} {last_name}".strip(),
            "title": person.get("title", ""),
            "email": "",
            "linkedin_url": person.get("linkedin_url", ""),
            "organization": org,
        }

    return enriched

# ---------------------------------------------------------------------------
# Airtable helpers
# ---------------------------------------------------------------------------

def airtable_headers():
    return {
        "Authorization": f"Bearer {AIRTABLE_PAT}",
        "Content-Type": "application/json",
    }


def ensure_table_exists():
    """Check if 'Target List' exists; create it if not."""
    print(f"\nChecking Airtable for '{AIRTABLE_TABLE_NAME}' table...")

    # Try reading one record – 200 means table exists
    url = f"{AIRTABLE_BASE_URL}/{AIRTABLE_TABLE_NAME}"
    resp = requests.get(url, headers=airtable_headers(), params={"maxRecords": 1})

    if resp.status_code == 200:
        print(f"  Table '{AIRTABLE_TABLE_NAME}' exists")
        return True

    # Table not found – attempt to create it via the metadata API
    print(f"  Table not found, creating '{AIRTABLE_TABLE_NAME}'...")
    table_schema = {
        "name": AIRTABLE_TABLE_NAME,
        "fields": [
            {"name": "Company", "type": "singleLineText"},
            {"name": "Website", "type": "url"},
            {"name": "Decision Maker", "type": "singleLineText"},
            {"name": "Title", "type": "singleLineText"},
            {"name": "Email", "type": "email"},
            {"name": "LinkedIn URL", "type": "url"},
            {
                "name": "Status",
                "type": "singleSelect",
                "options": {
                    "choices": [
                        {"name": "Researched"},
                        {"name": "Contacted"},
                        {"name": "Replied"},
                    ]
                },
            },
        ],
    }

    resp = requests.post(AIRTABLE_META_URL, headers=airtable_headers(), json=table_schema)
    if resp.status_code in (200, 201):
        print(f"  Created table '{AIRTABLE_TABLE_NAME}'")
        return True

    print(f"  Failed to create table ({resp.status_code}): {resp.text[:300]}")
    print("  Please create a table named 'Target List' in your Airtable base with columns:")
    print("    Company (text), Website (url), Decision Maker (text),")
    print("    Title (text), Email (email), LinkedIn URL (url), Status (single select)")
    return False


def push_to_airtable(records):
    """Create records in the Target List table (max 10 per request)."""
    url = f"{AIRTABLE_BASE_URL}/{AIRTABLE_TABLE_NAME}"
    created = 0

    for i in range(0, len(records), 10):
        batch = records[i : i + 10]
        payload = {"records": [{"fields": r} for r in batch]}

        resp = requests.post(url, headers=airtable_headers(), json=payload)
        if resp.status_code in (200, 201):
            created += len(batch)
            print(f"  Created {len(batch)} records in Airtable")
        else:
            print(f"  Airtable error ({resp.status_code}): {resp.text[:300]}")
            return created

        # Respect Airtable rate limit (5 req/sec)
        if i + 10 < len(records):
            time.sleep(0.25)

    return created

# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def run(company_name):
    # Validate config
    missing = []
    if not APOLLO_API_KEY:
        missing.append("APOLLO_API_KEY")
    if not AIRTABLE_PAT:
        missing.append("AIRTABLE_PAT")
    if not AIRTABLE_BASE_ID:
        missing.append("AIRTABLE_BASE_ID")
    if missing:
        print(f"Error: Missing config: {', '.join(missing)}")
        print("Set them in .env or as environment variables.")
        sys.exit(1)

    # Step 1 – Search Apollo
    people = search_people(company_name)
    if not people:
        print("No people found. Try a different company name or broaden the title filters.")
        return

    # Step 2 – Enrich each person to get emails & full details
    print(f"\nEnriching {len(people)} people...")
    enriched = []
    for person in people:
        details = enrich_person(person)
        if details:
            enriched.append(details)
        # Small delay to avoid hammering the API
        time.sleep(0.5)

    if not enriched:
        print("Enrichment returned no results.")
        return

    # Step 3 – Prepare Airtable records
    airtable_records = []
    print(f"\nPreparing {len(enriched)} records for Airtable:")
    print(f"  {'Name':<30} {'Title':<30} {'Email':<35} {'LinkedIn'}")
    print(f"  {'-'*30} {'-'*30} {'-'*35} {'-'*40}")

    for person in enriched:
        org = person.get("organization") or {}
        name = person.get("name") or f"{person.get('first_name', '')} {person.get('last_name', '')}".strip()
        email = person.get("email", "") or ""
        linkedin = person.get("linkedin_url", "") or ""
        title = person.get("title", "") or ""
        website = org.get("website_url", "") or ""
        company = org.get("name", "") or company_name

        print(f"  {name:<30} {title:<30} {email:<35} {linkedin}")

        airtable_records.append({
            "Company": company,
            "Website": website,
            "Decision Maker": name,
            "Title": title,
            "Email": email,
            "LinkedIn URL": linkedin,
            "Status": "Researched",
        })

    # Step 4 – Push to Airtable
    if not ensure_table_exists():
        print("\nCould not verify/create Airtable table. Aborting push.")
        print("Records prepared above can be added manually.")
        return

    print(f"\nPushing {len(airtable_records)} records to Airtable...")
    created = push_to_airtable(airtable_records)
    print(f"\nDone! Added {created}/{len(airtable_records)} decision-makers from '{company_name}' to Airtable.")


def main():
    if len(sys.argv) > 1:
        company = " ".join(sys.argv[1:])
    else:
        company = input("Enter company name: ").strip()

    if not company:
        print("Error: Company name is required.")
        sys.exit(1)

    run(company)


if __name__ == "__main__":
    main()
