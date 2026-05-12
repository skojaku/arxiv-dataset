# arXiv Dataset Pipeline

Snakemake pipeline that downloads the [arXiv metadata snapshot from Kaggle](https://www.kaggle.com/datasets/Cornell-University/arxiv) and preprocesses it into structured tables matching the [OpenAlex dataset](https://github.com/skojaku/openalex-dataset) format.

## Output files

| File | Columns |
|------|---------|
| `paper_table.csv` | `paper_id, arxiv_id, title, year, doi, update_date` |
| `category_table.csv` | `class_id, type, title, arxiv_id` |
| `paper_category_table.csv` | `paper_id, main_class_id, sub_class_id, sequence` |
| `abstracts.parquet` | `paper_id, abstract` |

## Prerequisites

- Python 3.8+
- [Snakemake](https://snakemake.readthedocs.io/)
- [Kaggle CLI](https://github.com/Kaggle/kaggle-api) with valid credentials
- Python packages: `polars`, `pyarrow`

## Usage

1. Configure paths in `config.yaml`:
   ```yaml
   raw_dir: "/data/datasets/arxiv/raw"
   output_dir: "/data/datasets/arxiv/preprocessed"
   ```

2. Run the pipeline:
   ```bash
   snakemake --cores all
   ```

This will:
1. Download the arXiv metadata snapshot from Kaggle (~1.7GB compressed, ~5GB uncompressed)
2. Parse the JSONL and produce the output tables

## Dataset stats (as of May 2026)

- **3,034,697** papers
- **214** categories (38 main groups, 176 subcategories)
- **5,237,026** paper-category assignments
