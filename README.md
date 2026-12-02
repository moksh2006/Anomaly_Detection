# LogGuard AI — Hybrid Log Anomaly Detection

LogGuard AI detects anomalous system-log patterns using the HDFS and BGL log datasets. The project includes preprocessing, model code, a Colab notebook, test logs, figures, a report, and a presentation.

## Repository contents

This repository is intended to contain the contents of the supplied `Group2_Anomaly_detection_Moksh.zip` archive, organized as follows:

```text
.
├── code/
│   ├── LogGuardAI_clean_frontend.ipynb
│   ├── logguard_ai.py
│   ├── LogGuardAI_preprocessing.ipynb
│   └── preprocess_logs.py
├── dataset/
│   ├── HDFS_sample/
│   ├── BGL_sample/
│   ├── preprocessed_sample/
│   ├── preprocessed_full/
│   └── DOWNLOAD_FULL_DATASET.txt
├── test_logs/
├── figures/
├── presentation/
└── report/
```

## Dataset availability

The supplied archive includes:

- HDFS and BGL sample raw logs, structured CSVs, and event-template CSVs.
- Full preprocessed HDFS data: 575,061 blocks.
- Full preprocessed BGL data: 21,881 windows.
- Full preprocessed sequence files and template files in compressed CSV format.

The full original raw HDFS and BGL log files are **not** included in the supplied archive. The source package documents how to download them from the Loghub/Zenodo dataset record (about 2.2 GB unzipped). The main notebook can download those raw datasets when required.

## Run in Google Colab

1. Open `code/LogGuardAI_clean_frontend.ipynb` in Google Colab.
2. Select a T4 GPU runtime if available (CPU is also supported, but slower).
3. Run the notebook cells in order and grant Google Drive access when prompted.
4. The notebook downloads the full raw datasets if they are not already available in its configured data location.
5. Review the evaluation metrics, plots, and app output in the final cells.

For preprocessing from raw logs, use `code/LogGuardAI_preprocessing.ipynb` or `code/preprocess_logs.py`.

## Test logs

- `test_logs/hdfs_test.log`: HDFS test blocks with injected anomaly cases.
- `test_logs/bgl_test.log`: BGL test windows containing alert examples.

The sample logs under `dataset/HDFS_sample/` and `dataset/BGL_sample/` can also be used for testing.

## Dataset citation

J. Zhu, S. He, P. He, J. Liu and M. R. Lyu, “Loghub: A large collection of system log datasets for AI-driven log analytics,” IEEE ISSRE, 2023.

- Loghub: https://github.com/logpai/loghub
- Dataset record: https://zenodo.org/records/8196385
- DOI: 10.5281/zenodo.8196385

## Privacy and data handling

Personal contact details and student identifiers have been omitted from this README. Keep API keys, passwords, personal contact information, and private credentials out of public commits. Use environment variables or local configuration files excluded by `.gitignore` for secrets.

## Important upload note

GitHub's regular repository file limit is 100 MB per file. The compressed preprocessed datasets in the supplied archive are below that limit; the complete raw logs are much larger when extracted. For large raw dataset archives, use GitHub Releases or Git LFS rather than committing extracted multi-gigabyte log files.
