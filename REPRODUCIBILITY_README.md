# Reproducibility Package

This folder keeps the clean reproducibility materials together.

## Contents

- `script/arxiv_bibliometric_pipeline.py`: final Python pipeline used to generate the outputs.
- `clean_dataset/filtered_ai_scm_thesis_corpus.csv`: clean thesis corpus in CSV format.
- `clean_dataset/filtered_ai_scm_thesis_corpus.jsonl`: clean thesis corpus in JSONL format.
- `clean_dataset/corpus_selection_summary.csv`: overview of all filtered corpora and recommended use.
- `raw_dataset_reference/RAW_DATASET_LOCATION.md`: reference to the raw arXiv snapshot used as input.

## Re-run Command

From the project root:

```powershell
python arxiv_bibliometric_pipeline.py --progress-every 100000
```

The full run processed 3,021,763 records and took about 108 minutes on this machine.
