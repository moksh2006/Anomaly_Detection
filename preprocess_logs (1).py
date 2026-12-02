"""
LogGuard AI - preprocessing script (HDFS and BGL)
=================================================
Turns the raw Loghub logs into a preprocessed dataset, using the same steps as the project notebook:

  1. Masking   : changing values are replaced -> <BLK>, <IP>, <HEX>, <PATH>, <NUM>
  2. Parsing   : Drain3 groups the masked lines into templates (message types)
  3. Grouping  : HDFS -> one sequence per file block (labels from anomaly_label.csv)
                 BGL  -> 30-minute windows, max 256 lines (label = 1 if any line is an alert)
  4. Splitting : chronological 60% train / 10% validation / 30% test (by sequence start time)

Output (in --out-dir):
  HDFS_templates.csv, HDFS_sequences.csv.gz
  BGL_templates.csv,  BGL_sequences.csv.gz

Usage:
  pip install drain3 pandas numpy requests
  python preprocess_logs.py                       # downloads both datasets from Zenodo if needed
  python preprocess_logs.py --data-dir ./data     # use files you already downloaded / unzipped
  python preprocess_logs.py --datasets BGL --max-lines 200000   # quick test on part of BGL

In Python:
  from preprocess_logs import preprocess
  templates, sequences = preprocess("HDFS", data_dir="data")
"""
import argparse
import os
import re
import zipfile
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

ZENODO = {
    "HDFS": "https://zenodo.org/records/8196385/files/HDFS_v1.zip?download=1",
    "BGL": "https://zenodo.org/records/8196385/files/BGL.zip?download=1",
}
ARCHIVE = {"HDFS": "HDFS_v1.zip", "BGL": "BGL.zip"}
WINDOW_SECONDS, MAX_EVENTS_PER_WINDOW = 1800, 256
TRAIN_FRAC, VAL_FRAC = 0.6, 0.1


# ---------------------------------------------------------------- parsing
class LogParser:
    """Regex masking + Drain3, with a cache so each unique masked message is parsed only once."""

    MASKS = [
        (re.compile(r"blk_-?\d+"), "<BLK>"),
        (re.compile(r"(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?"), "<IP>"),
        (re.compile(r"\b0x[0-9a-fA-F]+\b"), "<HEX>"),
        (re.compile(r"(?:/[\w.\-]+)+"), "<PATH>"),
        (re.compile(r"\b\d+\b"), "<NUM>"),
    ]

    def __init__(self, sim_th: float = 0.4, depth: int = 4):
        from drain3 import TemplateMiner
        from drain3.template_miner_config import TemplateMinerConfig
        cfg = TemplateMinerConfig()
        cfg.drain_sim_th, cfg.drain_depth = sim_th, depth
        cfg.profiling_enabled = False
        cfg.masking_instructions = []
        self.miner = TemplateMiner(persistence_handler=None, config=cfg)
        self.cache: Dict[str, int] = {}
        self.cluster_to_tid: Dict[int, int] = {}

    def parse(self, content: str) -> int:
        m = content
        for rx, tok in self.MASKS:
            m = rx.sub(tok, m)
        m = m.strip()
        tid = self.cache.get(m)
        if tid is None:
            cid = int(self.miner.add_log_message(m)["cluster_id"])
            tid = self.cluster_to_tid.setdefault(cid, len(self.cluster_to_tid))
            self.cache[m] = tid
        return tid

    def templates(self) -> List[str]:
        out = [""] * len(self.cluster_to_tid)
        for c in self.miner.drain.clusters:
            if c.cluster_id in self.cluster_to_tid:
                out[self.cluster_to_tid[c.cluster_id]] = c.get_template()
        return out


# ---------------------------------------------------------------- files
def _find(root: Path, name: str) -> Optional[Path]:
    hits = [p for p in sorted(root.rglob(name)) if p.is_file() and p.stat().st_size > 0] if root.exists() else []
    return hits[0] if hits else None


def ensure_files(ds: str, data_dir: Path) -> Dict[str, Path]:
    """Find the raw files under data_dir; download and unzip from Zenodo if they are missing."""
    need = {"log": f"{ds}.log"} | ({"labels": "anomaly_label.csv"} if ds == "HDFS" else {})
    found = {k: _find(data_dir, f) for k, f in need.items()}
    if all(found.values()):
        return found
    archive = _find(data_dir, ARCHIVE[ds])
    if archive is None:
        import requests
        data_dir.mkdir(parents=True, exist_ok=True)
        archive = data_dir / ARCHIVE[ds]
        print(f"Downloading {ARCHIVE[ds]} from Zenodo ...")
        with requests.get(ZENODO[ds], stream=True, timeout=60) as r:
            r.raise_for_status()
            with open(archive, "wb") as f:
                for chunk in r.iter_content(8 * 2**20):
                    f.write(chunk)
    print(f"Extracting {archive.name} ...")
    with zipfile.ZipFile(archive) as zf:
        zf.extractall(data_dir / ds)
    found = {k: _find(data_dir, f) for k, f in need.items()}
    missing = [need[k] for k, v in found.items() if v is None]
    if missing:
        raise FileNotFoundError(f"{ds}: could not find {missing} under {data_dir}")
    return found


def read_lines(path: Path, max_lines: Optional[int]) -> Iterable[str]:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for i, line in enumerate(f):
            if max_lines is not None and i >= max_lines:
                break
            yield line


# ---------------------------------------------------------------- grouping
BLK_RE = re.compile(r"blk_-?\d+")


def group_hdfs(lines: Iterable[str], parser: LogParser, label_map: Dict[str, int]) -> pd.DataFrame:
    """HDFS line: `date time pid level component: content`. One sequence per block id."""
    seqs: Dict[str, List[int]] = {}
    start: Dict[str, int] = {}
    for line in lines:
        parts = line.rstrip("\n").split(" ", 5)
        if len(parts) < 6:
            continue
        blks = set(BLK_RE.findall(parts[5]))
        if not blks:
            continue
        tid = parser.parse(parts[5].strip())
        t = int(parts[0] + parts[1]) if (parts[0] + parts[1]).isdigit() else 0
        for b in blks:
            if b not in seqs:
                seqs[b], start[b] = [], t
            seqs[b].append(tid)
    rows = [(b, start[b], label_map[b], len(ev), " ".join(map(str, ev))) for b, ev in seqs.items() if b in label_map]
    dropped = len(seqs) - len(rows)
    if dropped:
        print(f"  {dropped} blocks without a label were dropped")
    return pd.DataFrame(rows, columns=["block_id", "start_time", "label", "n_events", "event_template_ids"])


def group_bgl(lines: Iterable[str], parser: LogParser) -> pd.DataFrame:
    """BGL line: `label unix_ts date node time node type component level content`. Fixed time windows."""
    ts, tid, lab, cat = [], [], [], []
    for line in lines:
        parts = line.rstrip("\n").split(None, 9)
        if len(parts) < 9:
            continue
        try:
            t = int(parts[1])
        except ValueError:
            continue
        ts.append(t)
        tid.append(parser.parse(parts[9] if len(parts) == 10 else ""))
        lab.append(0 if parts[0] == "-" else 1)
        cat.append("" if parts[0] == "-" else parts[0])
    order = np.argsort(np.array(ts), kind="stable")
    rows, cur, w_start, w_id = [], [], None, 0

    def close():
        nonlocal w_id
        if cur:
            ev = [tid[i] for i in cur]
            ll = [lab[i] for i in cur]
            cats = sorted({cat[i] for i in cur if cat[i]})
            rows.append((w_id, ts[cur[0]], int(max(ll)), " ".join(cats), len(ev), " ".join(map(str, ev)), " ".join(map(str, ll))))
            w_id += 1

    for i in order:
        if cur and (ts[i] - w_start >= WINDOW_SECONDS or len(cur) >= MAX_EVENTS_PER_WINDOW):
            close()
            cur = []
        if not cur:
            w_start = ts[i]
        cur.append(i)
    close()
    return pd.DataFrame(rows, columns=["window_id", "start_time", "label", "anomaly_type", "n_events", "event_template_ids", "line_labels"])


def add_time_split(df: pd.DataFrame) -> pd.DataFrame:
    """Chronological split by start time: oldest 60% train, next 10% validation, newest 30% test."""
    order = np.argsort(df["start_time"].values, kind="stable")
    n = len(df)
    c1, c2 = int(TRAIN_FRAC * n), int((TRAIN_FRAC + VAL_FRAC) * n)
    split = np.empty(n, dtype=object)
    split[order[:c1]], split[order[c1:c2]], split[order[c2:]] = "train", "validation", "test"
    df["split"] = split
    return df


# ---------------------------------------------------------------- main API
def preprocess(ds: str, data_dir: str = "data", max_lines: Optional[int] = None) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Return (templates, sequences) DataFrames for 'HDFS' or 'BGL'."""
    ds = ds.upper()
    files = ensure_files(ds, Path(data_dir))
    parser = LogParser()
    print(f"[{ds}] parsing {files['log']} ...")
    lines = read_lines(files["log"], max_lines)
    if ds == "HDFS":
        lab = pd.read_csv(files["labels"])
        label_map = dict(zip(lab["BlockId"], (lab["Label"] == "Anomaly").astype(int)))
        seqs = group_hdfs(lines, parser, label_map)
    else:
        seqs = group_bgl(lines, parser)
    seqs = add_time_split(seqs)
    templates = pd.DataFrame({"template_id": range(len(parser.templates())), "template": parser.templates()})
    print(f"[{ds}] {len(seqs):,} sequences | {len(templates)} templates | anomalies {int(seqs['label'].sum()):,} "
          f"({seqs['label'].mean():.2%}) | split {seqs['split'].value_counts().to_dict()}")
    return templates, seqs


def main() -> None:
    ap = argparse.ArgumentParser(description="Preprocess HDFS / BGL logs (LogGuard AI)")
    ap.add_argument("--datasets", nargs="+", default=["HDFS", "BGL"], choices=["HDFS", "BGL"])
    ap.add_argument("--data-dir", default="data", help="folder with the raw files or zips (downloaded here if missing)")
    ap.add_argument("--out-dir", default="preprocessed", help="where the CSV files are written")
    ap.add_argument("--max-lines", type=int, default=None, help="only read the first N lines (quick test)")
    args = ap.parse_args()
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    for ds in args.datasets:
        templates, seqs = preprocess(ds, args.data_dir, args.max_lines)
        templates.to_csv(out / f"{ds}_templates.csv", index=False)
        seqs.to_csv(out / f"{ds}_sequences.csv.gz", index=False, compression="gzip")
        print(f"[{ds}] saved to {out.resolve()}")


if __name__ == "__main__":
    main()
