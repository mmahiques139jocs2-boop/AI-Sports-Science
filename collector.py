
import csv
import os
import time
import requests
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

FILE = Path("data/pubmed_studies.csv")
FILE.parent.mkdir(exist_ok=True)

QUERY = (
    '(tendon OR muscle OR bone OR neuromuscular OR '
    'biomechanics OR strength OR "resistance training" OR '
    '"exercise physiology" OR "sports science") AND '
    '(training OR exercise OR adaptation OR performance OR '
    'physiology OR biomechanics OR loading OR recovery)'
)

BASE = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
HEADERS = {"User-Agent": "AI-Sports-Science/1.0"}

# First run: collect up to 1,000 existing studies.
# Later runs: collect new studies from the last 7 days.
first_run = not FILE.exists()

term = QUERY
if not first_run:
    term += ' AND ("last 7 days"[dp])'

def search_pubmed():
    response = requests.get(
        BASE + "esearch.fcgi",
        params={
            "db": "pubmed",
            "term": term,
            "retmax": 1000,
            "sort": "pub date",
            "retmode": "json"
        },
        headers=HEADERS,
        timeout=60
    )
    response.raise_for_status()
    return response.json()["esearchresult"]["idlist"]

def fetch_batch(ids):
    response = requests.post(
        BASE + "efetch.fcgi",
        data={
            "db": "pubmed",
            "id": ",".join(ids),
            "retmode": "xml"
        },
        headers=HEADERS,
        timeout=120
    )
    response.raise_for_status()
    return ET.fromstring(response.content)

def get_text(element, path):
    node = element.find(path)
    return "".join(node.itertext()).strip() if node is not None else ""

def extract_records(root):
    records = []
    for article in root.findall(".//PubmedArticle"):
        pmid = get_text(article, ".//PMID")
        title = get_text(article, ".//ArticleTitle")
        abstract = " ".join(
            "".join(x.itertext())
            for x in article.findall(".//Abstract/AbstractText")
        )
        authors = [
            " ".join(filter(None, [
                get_text(a, "ForeName"),
                get_text(a, "LastName")
            ]))
            for a in article.findall(".//Author")
        ]
        journal = get_text(article, ".//Journal/Title")
        pubdate = get_text(article, ".//PubDate/Year")

        doi = ""
        for item in article.findall(".//ArticleId"):
            if item.get("IdType") == "doi":
                doi = item.text or ""
                break

        if pmid:
            records.append({
                "pmid": pmid,
                "title": title,
                "authors": "; ".join(authors),
                "journal": journal,
                "year": pubdate,
                "doi": doi,
                "abstract": abstract,
                "url": f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/",
                "retrieved_utc": datetime.now(timezone.utc).isoformat()
            })
    return records

existing = {}
if FILE.exists():
    with FILE.open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            existing[row["pmid"]] = row

ids = search_pubmed()
print(f"Found {len(ids)} publications.")

for start in range(0, len(ids), 200):
    batch = ids[start:start + 200]
    root = fetch_batch(batch)
    for record in extract_records(root):
        existing[record["pmid"]] = record
    time.sleep(0.5)

fields = [
    "pmid", "title", "authors", "journal",
    "year", "doi", "abstract", "url", "retrieved_utc"
]

with FILE.open("w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fields)
    writer.writeheader()
    writer.writerows(existing.values())

print(f"Saved {len(existing)} unique publications.")
