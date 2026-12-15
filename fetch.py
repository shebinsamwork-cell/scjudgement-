import json
import os
import re
from datetime import datetime, timezone
import duckdb
import pandas as pd

YEAR = 2025
S3_PARQUET_URL = (
    f"s3://indian-supreme-court-judgments/metadata/parquet/year={YEAR}/metadata.parquet"
)
OUTPUT_PATH = os.path.join("data", f"judgments_{YEAR}.json")

# Optional: Map known spelling/initial variants to a single canonical name
ALIAS_MAP = {
    # Example: "B V N": "B V NAGARATHNA",
}


def normalize_judge_name(name: str) -> str:
    if not name or not isinstance(name, str):
        return ""
    cleaned = name.upper()
    cleaned = re.sub(
        r"\b(HON'BLE|MR\.|MRS\.|MS\.|DR\.|JUSTICE|THE CHIEF JUSTICE|CJI|JJ?\.?)\b",
        "",
        cleaned,
    )
    cleaned = re.sub(r"[^A-Z\s]", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return ALIAS_MAP.get(cleaned, cleaned)


def split_bench(bench_str: str) -> list[str]:
    if not bench_str or not isinstance(bench_str, str):
        return []
    parts = re.split(r",|\bAND\b|&", bench_str, flags=re.IGNORECASE)
    names = [normalize_judge_name(p) for p in parts]
    # Deduplicate while preserving order
    seen = set()
    result = []
    for n in names:
        if len(n) > 2 and n not in seen:
            seen.add(n)
            result.append(n)
    return result


def main():
    os.makedirs("data", exist_ok=True)

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='ap-south-1';")
    con.execute("SET s3_access_key_id=''; SET s3_secret_access_key='';")

    query = f"""
        SELECT
            COALESCE(title, '') AS title,
            COALESCE(petitioner, '') AS petitioner,
            COALESCE(respondent, '') AS respondent,
            COALESCE(decision_date, '') AS decision_date,
            COALESCE(nc_display, '') AS nc_display,
            COALESCE(citation, '') AS citation,
            COALESCE(judge, '') AS judge_raw,
            COALESCE(author_judge, '') AS author_raw,
            COALESCE(disposal_nature, '') AS disposal_nature,
            COALESCE(path, '') AS path
        FROM read_parquet('{S3_PARQUET_URL}')
        ORDER BY decision_date DESC
    """
    df = con.execute(query).df()

    judgments = []
    judge_stats: dict[str, dict] = {}

    def ensure_judge(j_name: str):
        if j_name not in judge_stats:
            judge_stats[j_name] = {
                "name": j_name,
                "authored_count": 0,
                "bench_count": 0,
                "authored_ids": [],
                "bench_ids": [],
            }

    for idx, row in df.iterrows():
        author = normalize_judge_name(row["author_raw"])
        bench = split_bench(row["judge_raw"])

        # Ensure author is also counted in bench if missing from bench string
        if author and author not in bench:
            bench.append(author)

        record = {
            "id": int(idx),
            "title": row["title"].strip(),
            "date": row["decision_date"].strip(),
            "nc": row["nc_display"].strip(),
            "citation": row["citation"].strip(),
            "author": author,
            "bench": bench,
            "disposal": row["disposal_nature"].strip() or "Not Specified",
            "pdf_url": (
                f"https://indian-supreme-court-judgments.s3.ap-south-1.amazonaws.com/data/pdf/year={YEAR}/english/{row['path'].lstrip('/')}"
                if row["path"].strip()
                else ""
            ),
        }
        judgments.append(record)

        if author:
            ensure_judge(author)
            judge_stats[author]["authored_count"] += 1
            judge_stats[author]["authored_ids"].append(int(idx))

        for b_judge in bench:
            ensure_judge(b_judge)
            judge_stats[b_judge]["bench_count"] += 1
            judge_stats[b_judge]["bench_ids"].append(int(idx))

    sorted_judges = sorted(
        judge_stats.values(),
        key=lambda x: (-x["authored_count"], -x["bench_count"], x["name"]),
    )

    payload = {
        "meta": {
            "year": YEAR,
            "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "total_judgments": len(judgments),
            "total_authored_attributed": sum(1 for j in judgments if j["author"]),
            "total_judges": len(sorted_judges),
        },
        "judges": sorted_judges,
        "judgments": judgments,
    }

    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)

    print(
        f"Saved {len(judgments)} judgments across {len(sorted_judges)} judges to {OUTPUT_PATH}"
    )


if __name__ == "__main__":
    main()
