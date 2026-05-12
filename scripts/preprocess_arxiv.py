"""Preprocess the arXiv Kaggle JSON dump into structured tables.

Reads the JSONL file line-by-line to keep memory usage low, and produces:
  - paper_table.csv
  - category_table.csv
  - paper_category_table.csv
  - abstracts.parquet
"""

import json
import logging
import os
import re

import pyarrow as pa
import pyarrow.parquet as pq
import polars as pl

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Snakemake or standalone
# ---------------------------------------------------------------------------
if "snakemake" in dir():
    raw_json = snakemake.params["raw_json"]
    output_paper_table = snakemake.output["paper_table"]
    output_category_table = snakemake.output["category_table"]
    output_paper_category_table = snakemake.output["paper_category_table"]
    output_abstracts = snakemake.output["abstracts"]
else:
    raw_json = "/data/datasets/arxiv/raw/arxiv-metadata-oai-snapshot.json"
    output_paper_table = "/data/datasets/arxiv/preprocessed/paper_table.csv"
    output_category_table = "/data/datasets/arxiv/preprocessed/category_table.csv"
    output_paper_category_table = "/data/datasets/arxiv/preprocessed/paper_category_table.csv"
    output_abstracts = "/data/datasets/arxiv/preprocessed/abstracts.parquet"

# ---------------------------------------------------------------------------
# arXiv category taxonomy: main groups
# ---------------------------------------------------------------------------
MAIN_CATEGORY_MAP = {
    "astro-ph": "Astrophysics",
    "cond-mat": "Condensed Matter",
    "cs": "Computer Science",
    "econ": "Economics",
    "eess": "Electrical Engineering and Systems Science",
    "gr-qc": "General Relativity and Quantum Cosmology",
    "hep-ex": "High Energy Physics - Experiment",
    "hep-lat": "High Energy Physics - Lattice",
    "hep-ph": "High Energy Physics - Phenomenology",
    "hep-th": "High Energy Physics - Theory",
    "math": "Mathematics",
    "math-ph": "Mathematical Physics",
    "nlin": "Nonlinear Sciences",
    "nucl-ex": "Nuclear Experiment",
    "nucl-th": "Nuclear Theory",
    "physics": "Physics",
    "q-bio": "Quantitative Biology",
    "q-fin": "Quantitative Finance",
    "quant-ph": "Quantum Physics",
    "stat": "Statistics",
}


def extract_main_category(cat_str):
    """Extract main category group from an arXiv category string like 'cs.AI'."""
    parts = cat_str.split(".")
    main = parts[0]
    return main


def extract_year(versions, update_date):
    """Extract the publication year from the first version date or update_date."""
    if versions:
        try:
            # versions is a list of dicts with "created" key
            # e.g. "Mon, 2 Apr 2007 19:18:42 GMT"
            first = versions[0].get("created", "")
            match = re.search(r"\b(\d{4})\b", first)
            if match:
                return int(match.group(1))
        except (IndexError, KeyError, TypeError):
            pass
    if update_date:
        try:
            return int(update_date[:4])
        except (ValueError, TypeError):
            pass
    return None


# ---------------------------------------------------------------------------
# Pass 1: Read JSON, collect all data
# ---------------------------------------------------------------------------
log.info(f"Reading {raw_json} ...")

paper_ids = []
arxiv_ids = []
titles = []
years = []
dois = []
update_dates = []
abstracts_list = []
paper_categories = []  # list of (paper_id, [categories])

all_sub_categories = set()  # track all unique sub-categories (e.g., "cs.AI")
all_main_categories = set()  # track all unique main categories (e.g., "cs")

with open(raw_json, "r", encoding="utf-8") as f:
    for pid, line in enumerate(f):
        record = json.loads(line)

        arxiv_id = record.get("id", "")
        title = record.get("title", "").replace("\n", " ").strip()
        title = re.sub(r"\s+", " ", title)
        abstract = record.get("abstract", "").strip()
        doi = record.get("doi", "")
        update_date = record.get("update_date", "")
        versions = record.get("versions", [])
        cats = record.get("categories", "").split()

        year = extract_year(versions, update_date)

        paper_ids.append(pid)
        arxiv_ids.append(arxiv_id)
        titles.append(title)
        years.append(year)
        dois.append(doi if doi else "")
        update_dates.append(update_date if update_date else "")
        abstracts_list.append(abstract)
        paper_categories.append((pid, cats))

        for c in cats:
            all_sub_categories.add(c)
            all_main_categories.add(extract_main_category(c))

        if (pid + 1) % 500_000 == 0:
            log.info(f"  Read {pid + 1:,} papers...")

n_papers = len(paper_ids)
log.info(f"Total papers: {n_papers:,}")

# ---------------------------------------------------------------------------
# Build category table
# ---------------------------------------------------------------------------
log.info("Building category table...")

# Main categories (sorted)
main_cats_sorted = sorted(all_main_categories)
main_cat_to_id = {c: i for i, c in enumerate(main_cats_sorted)}

# Sub categories (sorted)
sub_cats_sorted = sorted(all_sub_categories)
offset = len(main_cats_sorted)
sub_cat_to_id = {c: offset + i for i, c in enumerate(sub_cats_sorted)}

# Build category_table
cat_class_ids = list(range(len(main_cats_sorted) + len(sub_cats_sorted)))
cat_types = ["main"] * len(main_cats_sorted) + ["sub"] * len(sub_cats_sorted)
cat_titles = [
    MAIN_CATEGORY_MAP.get(c, c) for c in main_cats_sorted
] + sub_cats_sorted

cat_df = pl.DataFrame({
    "class_id": cat_class_ids,
    "type": cat_types,
    "title": cat_titles,
    "arxiv_id": main_cats_sorted + sub_cats_sorted,
})

os.makedirs(os.path.dirname(output_category_table), exist_ok=True)
cat_df.write_csv(output_category_table)
log.info(f"  Categories: {len(cat_df)} ({len(main_cats_sorted)} main, {len(sub_cats_sorted)} sub)")

# ---------------------------------------------------------------------------
# Build paper_category_table
# ---------------------------------------------------------------------------
log.info("Building paper-category table...")

pc_paper_ids = []
pc_main_class_ids = []
pc_sub_class_ids = []
pc_sequences = []

for pid, cats in paper_categories:
    for seq, cat in enumerate(cats):
        main = extract_main_category(cat)
        main_class_id = main_cat_to_id.get(main, -1)
        sub_class_id = sub_cat_to_id.get(cat, -1)

        pc_paper_ids.append(pid)
        pc_main_class_ids.append(main_class_id)
        pc_sub_class_ids.append(sub_class_id)
        pc_sequences.append(seq)

paper_cat_df = pl.DataFrame({
    "paper_id": pc_paper_ids,
    "main_class_id": pc_main_class_ids,
    "sub_class_id": pc_sub_class_ids,
    "sequence": pc_sequences,
})

paper_cat_df.write_csv(output_paper_category_table)
log.info(f"  Paper-category assignments: {len(paper_cat_df):,}")

# ---------------------------------------------------------------------------
# Build paper_table
# ---------------------------------------------------------------------------
log.info("Building paper table...")

paper_df = pl.DataFrame({
    "paper_id": paper_ids,
    "arxiv_id": arxiv_ids,
    "title": titles,
    "year": years,
    "doi": dois,
    "update_date": update_dates,
})

paper_df.write_csv(output_paper_table)
log.info(f"  Papers: {len(paper_df):,}")

# ---------------------------------------------------------------------------
# Build abstracts parquet
# ---------------------------------------------------------------------------
log.info("Building abstracts.parquet...")

CHUNK_SIZE = 1_000_000
schema = pa.schema([
    ("paper_id", pa.int64()),
    ("abstract", pa.large_string()),
])

writer = pq.ParquetWriter(output_abstracts, schema, compression="snappy")
total = 0

for start in range(0, n_papers, CHUNK_SIZE):
    end = min(start + CHUNK_SIZE, n_papers)
    chunk_ids = paper_ids[start:end]
    chunk_abs = abstracts_list[start:end]

    table = pa.table({
        "paper_id": pa.array(chunk_ids, type=pa.int64()),
        "abstract": pa.array(chunk_abs, type=pa.large_string()),
    })
    writer.write_table(table)
    total += len(chunk_ids)
    log.info(f"  Written {total:,} abstracts...")

writer.close()
log.info(f"  Total abstracts: {total:,}")

log.info("Done!")
