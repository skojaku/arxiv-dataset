"""
arXiv Dataset Pipeline

Downloads the arXiv metadata snapshot from Kaggle and preprocesses it into
structured tables (papers, categories, abstracts) matching the OpenAlex format.

Output files:
  - paper_table.csv:          paper_id, arxiv_id, title, year, doi, update_date
  - category_table.csv:       class_id, type, title
  - paper_category_table.csv: paper_id, main_class_id, sub_class_id, sequence
  - abstracts.parquet:        paper_id, abstract

Usage:
    snakemake --cores all
    snakemake -n              # Dry run
"""

from os.path import join as j

configfile: "config.yaml"

# =============================================================================
# Directories
# =============================================================================

RAW_DIR = config.get("raw_dir", "/data/datasets/arxiv/raw")
OUTPUT_DIR = config.get("output_dir", "/data/datasets/arxiv/preprocessed")

# =============================================================================
# File paths
# =============================================================================

RAW_JSON = j(RAW_DIR, "arxiv-metadata-oai-snapshot.json")
SYNC_SENTINEL = j(RAW_DIR, ".download_complete")

PAPER_TABLE = j(OUTPUT_DIR, "paper_table.csv")
CATEGORY_TABLE = j(OUTPUT_DIR, "category_table.csv")
PAPER_CATEGORY_TABLE = j(OUTPUT_DIR, "paper_category_table.csv")
ABSTRACTS = j(OUTPUT_DIR, "abstracts.parquet")

# =============================================================================
# Rules
# =============================================================================

rule all:
    input:
        PAPER_TABLE,
        CATEGORY_TABLE,
        PAPER_CATEGORY_TABLE,
        ABSTRACTS,


rule download_arxiv:
    output:
        sentinel = SYNC_SENTINEL,
    params:
        raw_dir = RAW_DIR,
    shell:
        """
        mkdir -p "{params.raw_dir}"
        kaggle datasets download Cornell-University/arxiv \
            -p "{params.raw_dir}" --unzip
        touch "{output.sentinel}"
        """


rule preprocess_arxiv:
    input:
        sentinel = SYNC_SENTINEL,
    params:
        raw_json = RAW_JSON,
    output:
        paper_table = PAPER_TABLE,
        category_table = CATEGORY_TABLE,
        paper_category_table = PAPER_CATEGORY_TABLE,
        abstracts = ABSTRACTS,
    script:
        "scripts/preprocess_arxiv.py"
