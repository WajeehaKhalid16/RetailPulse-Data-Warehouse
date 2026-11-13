"""
Builds the submission ZIP (assignment Section 13):  submission/WajeehaKhalid_23i-2610_Project.zip

    py make_submission.py            final ZIP - refuses while "[TO BE FILLED" placeholders remain
    py make_submission.py --draft    draft ZIP (..._DRAFT.zip) even with placeholders

Only reads the project; it never changes or deletes project files. Included:
  Create-DW, Mesh-Join (source + requirements), Queries-DW, Data (the three CSVs, the note, the two
  stats files - not the 23 MB raw Excel file), Project-Report, ReadMe, tests (optional extra).
Excluded: Data/raw, stray/temporary files, caches, docs (working notes), logs, this script.
"""

import os
import re
import sys
import zipfile

PROJECT = os.path.dirname(os.path.abspath(__file__))
NAME = "WajeehaKhalid_23i-2610_Project"
REQUIRED_FOLDERS = ["Create-DW", "Mesh-Join", "Queries-DW", "Data", "Project-Report", "ReadMe"]
REQUIRED_FILES = [
    "Create-DW/create_dw.sql", "Mesh-Join/main.py", "Mesh-Join/meshjoin.py", "Mesh-Join/requirements.txt",
    "Queries-DW/olap_queries.sql", "Data/online_sales_stream.csv", "Data/customer_master_data.csv",
    "Data/product_master_data.csv", "Data/data_source_and_preparation.txt", "ReadMe/README.md",
]
DATA_FILES = ["online_sales_stream.csv", "customer_master_data.csv", "product_master_data.csv",
              "data_source_and_preparation.txt", "cleaning_counts.json", "preparation_stats.json"]


def collect():
    files = []
    for folder, exts in (("Create-DW", (".sql",)), ("Mesh-Join", (".py", ".txt")), ("Queries-DW", (".sql",)),
                         ("Project-Report", (".docx", ".pdf")), ("ReadMe", (".md",)), ("tests", (".py",))):
        base = os.path.join(PROJECT, folder)
        for name in sorted(os.listdir(base)) if os.path.isdir(base) else []:
            path = os.path.join(base, name)
            if os.path.isfile(path) and name.endswith(exts) and not name.startswith(("~$", ".")):
                files.append(f"{folder}/{name}")
    files += [f"Data/{n}" for n in DATA_FILES if os.path.isfile(os.path.join(PROJECT, "Data", n))]
    return files


def placeholders(files):
    found = []
    for rel in files:
        path = os.path.join(PROJECT, rel)
        if rel.endswith(".docx"):
            with zipfile.ZipFile(path) as z:
                text = re.sub(r"<[^>]+>", "", z.read("word/document.xml").decode("utf-8"))
        elif rel.endswith((".md", ".txt", ".sql")):
            text = open(path, encoding="utf-8").read()
        else:
            continue
        n = text.count("[TO BE FILLED")
        if n:
            found.append((rel, n))
    return found


def main():
    draft = "--draft" in sys.argv[1:]
    problems = [f"missing folder {f}" for f in REQUIRED_FOLDERS if not os.path.isdir(os.path.join(PROJECT, f))]
    problems += [f"missing file {f}" for f in REQUIRED_FILES if not os.path.isfile(os.path.join(PROJECT, f))]
    files = collect()
    if not any(f.startswith("Project-Report/") for f in files):
        problems.append("Project-Report has no report file")
    if problems:
        print("NOT BUILT:\n  " + "\n  ".join(problems))
        return 1
    open_items = placeholders(files)
    for rel, n in open_items:
        print(f"  placeholder(s) still open: {rel} ({n})")
    if open_items and not draft:
        print("NOT BUILT: fill the [TO BE FILLED ...] placeholders first, or use --draft.")
        return 1
    out_dir = os.path.join(PROJECT, "submission")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, f"{NAME}{'_DRAFT' if draft else ''}.zip")
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for rel in files:
            z.write(os.path.join(PROJECT, rel), f"{NAME}/{rel}")
    print(f"{'DRAFT ' if draft else ''}ZIP written: {out}  ({len(files)} files, {os.path.getsize(out):,} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
