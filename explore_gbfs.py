"""Stage 0: explore the Bicloo (Nantes) GBFS feed before designing anything.

GBFS (General Bikeshare Feed Specification) is an open standard: a root file lists the
available feeds, and each feed is a small JSON document. We look at the data, probe its
quality, and save the raw response so later stages can replay it.
"""
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

ROOT_URL = "https://api.cyclocity.fr/contracts/nantes/gbfs/gbfs.json"
SNAPSHOT_DIR = Path("data/snapshots")


def get_json(url):
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    return response.json()


def as_utc(epoch_seconds):
    return pd.to_datetime(epoch_seconds, unit="s", utc=True)


def main():
    now = datetime.now(timezone.utc)

    root = get_json(ROOT_URL)
    print(f"GBFS version: {root.get('version')} | ttl: {root.get('ttl')} s | "
          f"published at: {as_utc(root['last_updated']) if root.get('last_updated') else 'n/a'}")

    language = next(iter(root["data"]))  # the feed list sits under a language key
    feeds = {feed["name"]: feed["url"] for feed in root["data"][language]["feeds"]}
    print("Feeds offered:", ", ".join(sorted(feeds)))

    information = get_json(feeds["station_information"])
    status = get_json(feeds["station_status"])

    # Keep the raw response: this is the start of a replayable archive.
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    snapshot = SNAPSHOT_DIR / f"station_status_{now:%Y%m%dT%H%M%SZ}.json"
    snapshot.write_text(json.dumps(status), encoding="utf-8")
    print("Saved raw snapshot:", snapshot)

    info = pd.DataFrame(information["data"]["stations"])
    stat = pd.DataFrame(status["data"]["stations"])
    print(f"\nstation_information: {len(info)} rows, columns = {info.columns.tolist()}")
    print(f"station_status:      {len(stat)} rows, columns = {stat.columns.tolist()}")

    # --- Data quality probes -------------------------------------------------
    print("\n--- Quality probes ---")
    print("Duplicate station_id in information:", int(info["station_id"].duplicated().sum()))
    print("Duplicate station_id in status:     ", int(stat["station_id"].duplicated().sum()))

    joined = info.merge(stat, on="station_id", how="outer", indicator=True, suffixes=("_info", "_status"))
    print("Join between the two feeds:", joined["_merge"].value_counts().to_dict())

    for column in ("num_bikes_available", "num_docks_available", "last_reported"):
        if column in stat.columns:
            print(f"Missing {column}:", int(stat[column].isna().sum()))

    if {"num_bikes_available", "num_docks_available", "capacity"} <= set(joined.columns):
        total = joined["num_bikes_available"] + joined["num_docks_available"]
        comparable = total.notna() & joined["capacity"].notna()
        mismatches = (total[comparable] != joined.loc[comparable, "capacity"]).sum()
        print("Stations where bikes + docks != capacity:", int(mismatches))

    if "last_reported" in stat.columns:
        reported = as_utc(stat["last_reported"].dropna())
        age_minutes = (pd.Timestamp(now) - reported).dt.total_seconds() / 60
        print(f"Age of station reports (minutes): min {age_minutes.min():.1f}, "
              f"median {age_minutes.median():.1f}, max {age_minutes.max():.1f}")

    if "num_bikes_available" in stat.columns:
        print("Stations with 0 bikes right now:", int((stat["num_bikes_available"] == 0).sum()))

    print("\nFirst rows of the joined table:")
    print(joined.head().to_string())


if __name__ == "__main__":
    main()
