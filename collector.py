import csv
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

DATA = Path("data")
DATA.mkdir(exist_ok=True)
OUT = DATA / "studies.csv"
STATE_FILE = DATA / "collector_state.json"
LOG = DATA / "collector.log"

# Maximum runtime per execution. GitHub Actions will stop the job at 350 minutes.
MAX_RUNTIME_SECONDS = int(os.getenv("MAX_RUNTIME_SECONDS", "18000"))
SAVE_EVERY = 100
REQUEST_TIMEOUT = 60
HEADERS = {"User-Agent": "AI-Sports-Science/2.0 (research metadata collector)"}

QUERY_WORDS = (
    'tendon OR tendons OR ligament OR ligaments OR muscle OR muscular OR '
    'myofibril OR hypertrophy OR bone OR skeletal OR osteogenesis OR '
    'neuromuscular OR neural OR biomechanics OR "motor control" OR strength OR '
    '"resistance training" OR power OR explosiveness OR endurance OR '
    '"exercise physiology" OR "sports science" OR rehabilitation OR recovery'
)
PUBMED_QUERY = f'({QUERY_WORDS}) AND (training OR exercise OR adaptation OR performance OR physiology OR biomechanics OR loading OR recovery)'
EPMC_QUERY = f'({QUERY_WORDS}) AND (training OR exercise OR adaptation OR performance OR physiology OR biomechanics OR loading OR recovery)'
OPENALEX_QUERY = QUERY_WORDS

SESSION = requests.Session()
SESSION.headers.update(HEADERS)


def now():
    return datetime.now(timezone.utc).isoformat()


def log(message):
    line = f"[{now()}] {message}"
    print(line, flush=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def load_state():
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception as exc:
            log(f"Could not read state; starting fresh: {exc}")
    return {
        "pubmed_retstart": 0,
        "epmc_cursor": "*",
        "openalex_cursor": "*",
        "completed": {"pubmed": False, "europe_pmc": False, "openalex": False},
    }


def save_state(state):
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)


def load_records():
    records = {}
    # Import the previous collector's CSV as well, so the existing library is preserved.
    legacy_file = DATA / "pubmed_studies.csv"
    for path in (OUT, legacy_file):
        if not path.exists():
            continue
        with path.open(encoding="utf-8", newline="") as f:
            for old_row in csv.DictReader(f):
                row = dict(old_row)
                row.setdefault("source", "PubMed" if row.get("pmid") else "unknown")
                row.setdefault("source_id", row.get("pmid", ""))
                row.setdefault("publication_type", "")
                row.setdefault("categories", classify(row.get("title", ""), row.get("abstract", "")))
                row.setdefault("relevance_score", relevance_score(row.get("title", ""), row.get("abstract", "")))
                row.setdefault("pmcid", "")
                row.setdefault("openalex_id", "")
                row.setdefault("dedupe_key", "")
                key = row.get("dedupe_key") or make_key(row)
                if key:
                    records[key] = row
    return records


def make_key(row):
    doi = (row.get("doi") or "").strip().lower()
    pmid = (row.get("pmid") or "").strip()
    source_id = (row.get("source_id") or "").strip()
    if doi:
        return "doi:" + doi
    if pmid:
        return "pmid:" + pmid
    if source_id:
        return (row.get("source") or "unknown") + ":" + source_id
    return ""


def classify(title, abstract, pub_types=""):
    text = f"{title} {abstract} {pub_types}".lower()
    rules = {
        "muscle": ["muscle", "muscular", "myofibr", "hypertrophy", "atrophy", "sarcopenia"],
        "tendons_ligaments": ["tendon", "tendin", "ligament", "enthesis"],
        "bones": ["bone", "skeletal", "osteogenesis", "osteoporosis", "bone mineral"],
        "nervous_system": ["neuromuscular", "nervous system", "motor unit", "motor control", "neural", "electromyography", "emg"],
        "biomechanics": ["biomechan", "kinematic", "kinetic", "ground reaction", "joint moment", "motion capture"],
        "strength_power": ["strength", "resistance training", "power", "explosive", "velocity-based", "force-velocity", "weightlifting"],
        "endurance": ["endurance", "aerobic", "anaerobic", "vo2", "oxygen uptake", "cardiorespiratory"],
        "training_recovery": ["training", "exercise", "periodization", "recovery", "fatigue", "loading", "overtraining"],
        "nutrition_metabolism": ["nutrition", "protein", "diet", "energy availability", "glycogen", "metabolism", "supplement"],
        "rehabilitation_injury": ["rehabilitation", "injury", "return to sport", "pain", "treatment", "clinical"],
    }
    found = [category for category, terms in rules.items() if any(term in text for term in terms)]
    return ";".join(found) if found else "unclassified"


def relevance_score(title, abstract):
    text = f"{title} {abstract}".lower()
    terms = ["training", "exercise", "strength", "muscle", "tendon", "bone", "biomechan", "performance", "adaptation", "power", "neuromuscular", "recovery"]
    hits = sum(1 for term in terms if term in text)
    return min(100, round(100 * hits / len(terms)))


def write_records(records):
    fields = [
        "dedupe_key", "source", "source_id", "pmid", "pmcid", "openalex_id",
        "doi", "title", "authors", "journal", "year", "publication_type",
        "abstract", "categories", "relevance_score", "url", "retrieved_utc"
    ]
    tmp = OUT.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in records.values():
            writer.writerow({field: row.get(field, "") for field in fields})
    tmp.replace(OUT)


def upsert(records, row):
    key = make_key(row)
    if not key:
        return
    row["dedupe_key"] = key
    old = records.get(key, {})
    # Prefer retaining a previously captured abstract if the new source lacks one.
    for field in ("abstract", "authors", "journal", "year", "pmid", "pmcid", "openalex_id", "doi"):
        if not row.get(field) and old.get(field):
            row[field] = old[field]
    records[key] = row


def timed_out(started):
    return time.monotonic() - started >= MAX_RUNTIME_SECONDS


def request_json(url, params=None):
    response = SESSION.get(url, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


def run_pubmed(records, state, started):
    if state["completed"].get("pubmed"):
        return
    base = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
    retstart = int(state.get("pubmed_retstart", 0))
    while not timed_out(started):
        data = request_json(base + "esearch.fcgi", {
            "db": "pubmed", "term": PUBMED_QUERY, "retmax": 200,
            "retstart": retstart, "sort": "relevance", "retmode": "json"
        })["esearchresult"]
        ids = data.get("idlist", [])
        count = int(data.get("count", 0))
        if not ids:
            state["completed"]["pubmed"] = True
            break
        response = SESSION.post(base + "efetch.fcgi", data={"db": "pubmed", "id": ",".join(ids), "retmode": "xml"}, timeout=120)
        response.raise_for_status()
        import xml.etree.ElementTree as ET
        root = ET.fromstring(response.content)
        for article in root.findall(".//PubmedArticle"):
            def txt(path):
                node = article.find(path)
                return "".join(node.itertext()).strip() if node is not None else ""
            pmid = txt(".//PMID")
            title = txt(".//ArticleTitle")
            abstract = " ".join("".join(x.itertext()).strip() for x in article.findall(".//Abstract/AbstractText"))
            authors = []
            for author in article.findall(".//Author"):
                name = " ".join(filter(None, [txt_from(author, "ForeName"), txt_from(author, "LastName")]))
                if name:
                    authors.append(name)
            doi = ""
            for item in article.findall(".//ArticleId"):
                if item.get("IdType") == "doi":
                    doi = item.text or ""
                    break
            year = txt(".//PubDate/Year")
            types = ";".join(x.text or "" for x in article.findall(".//PublicationTypeList/PublicationType"))
            if pmid:
                upsert(records, {
                    "source": "PubMed", "source_id": pmid, "pmid": pmid,
                    "doi": doi, "title": title, "authors": "; ".join(authors),
                    "journal": txt(".//Journal/Title"), "year": year,
                    "publication_type": types, "abstract": abstract,
                    "categories": classify(title, abstract, types),
                    "relevance_score": relevance_score(title, abstract),
                    "url": f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/", "retrieved_utc": now()
                })
        retstart += len(ids)
        state["pubmed_retstart"] = retstart
        save_state(state)
        write_records(records)
        log(f"PubMed progress: {retstart}/{count}; stored unique records: {len(records)}")
        if retstart >= count:
            state["completed"]["pubmed"] = True
            break
        time.sleep(0.35)
    save_state(state)


def txt_from(element, path):
    node = element.find(path)
    return "".join(node.itertext()).strip() if node is not None else ""


def run_epmc(records, state, started):
    if state["completed"].get("europe_pmc"):
        return
    cursor = state.get("epmc_cursor", "*")
    url = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
    while not timed_out(started):
        data = request_json(url, {
            "query": EPMC_QUERY, "format": "json", "pageSize": 1000,
            "cursorMark": cursor, "resultType": "core", "sort": "RELEVANCE"
        })
        results = data.get("resultList", {}).get("result", [])
        if not results:
            state["completed"]["europe_pmc"] = True
            break
        for item in results:
            title = item.get("title", "") or ""
            abstract = item.get("abstractText", "") or ""
            pmid = item.get(" PMID", "") or item.get("pmid", "") or ""
            doi = item.get("doi", "") or ""
            pmcid = item.get("pmcid", "") or ""
            source_id = pmid or pmcid or doi or item.get("id", "")
            if not source_id:
                continue
            author = item.get("authorString", "") or ""
            journal = item.get("journalTitle", "") or ""
            year = item.get("firstPublicationDate", "")[:4]
            types = ";".join(item.get("pubTypeList", {}).get("pubType", []) or [])
            url_out = f"https://europepmc.org/article/MED/{pmid}" if pmid else (f"https://europepmc.org/article/PMC/{pmcid}" if pmcid else f"https://europepmc.org/search?query=EXT_ID:{source_id}")
            upsert(records, {
                "source": "Europe PMC", "source_id": source_id, "pmid": pmid,
                "pmcid": pmcid, "doi": doi, "title": title, "authors": author,
                "journal": journal, "year": year, "publication_type": types,
                "abstract": abstract, "categories": classify(title, abstract, types),
                "relevance_score": relevance_score(title, abstract),
                "url": url_out, "retrieved_utc": now()
            })
        next_cursor = data.get("nextCursorMark")
        if not next_cursor or next_cursor == cursor:
            state["completed"]["europe_pmc"] = True
            break
        cursor = next_cursor
        state["epmc_cursor"] = cursor
        save_state(state)
        write_records(records)
        log(f"Europe PMC progress: stored unique records: {len(records)}")
        time.sleep(0.25)
    save_state(state)


def abstract_from_inverted_index(index):
    if not isinstance(index, dict):
        return ""
    words = {}
    for word, positions in index.items():
        for pos in positions:
            words[int(pos)] = word
    return " ".join(words[pos] for pos in sorted(words))


def run_openalex(records, state, started):
    if state["completed"].get("openalex"):
        return
    cursor = state.get("openalex_cursor", "*")
    url = "https://api.openalex.org/works"
    while not timed_out(started):
        data = request_json(url, {
            "search": OPENALEX_QUERY, "per-page": 200, "cursor": cursor,
            "select": "id,doi,title,publication_year,authorships,primary_location,biblio,abstract_inverted_index,type"
        })
        results = data.get("results", [])
        if not results:
            state["completed"]["openalex"] = True
            break
        for item in results:
            title = item.get("title", "") or ""
            abstract = abstract_from_inverted_index(item.get("abstract_inverted_index"))
            doi = (item.get("doi") or "").replace("https://doi.org/", "")
            openalex_id = item.get("id", "")
            source_id = openalex_id or doi
            if not source_id:
                continue
            authors = []
            for authorship in item.get("authorships", []) or []:
                author = (authorship.get("author") or {}).get("display_name")
                if author:
                    authors.append(author)
            source = item.get("primary_location") or {}
            source = source.get("source") or {}
            upsert(records, {
                "source": "OpenAlex", "source_id": source_id,
                "openalex_id": openalex_id, "doi": doi, "title": title,
                "authors": "; ".join(authors), "journal": source.get("display_name", ""),
                "year": item.get("publication_year", ""),
                "publication_type": item.get("type", ""), "abstract": abstract,
                "categories": classify(title, abstract, item.get("type", "")),
                "relevance_score": relevance_score(title, abstract),
                "url": openalex_id or (f"https://doi.org/{doi}" if doi else ""),
                "retrieved_utc": now()
            })
        next_cursor = (data.get("meta") or {}).get("next_cursor")
        if not next_cursor or next_cursor == cursor:
            state["completed"]["openalex"] = True
            break
        cursor = next_cursor
        state["openalex_cursor"] = cursor
        save_state(state)
        write_records(records)
        log(f"OpenAlex progress: stored unique records: {len(records)}")
        time.sleep(0.2)
    save_state(state)


def main():
    started = time.monotonic()
    records = load_records()
    state = load_state()
    log(f"Starting collection. Existing unique records: {len(records)}")
    for name, function in (("PubMed", run_pubmed), ("Europe PMC", run_epmc), ("OpenAlex", run_openalex)):
        if timed_out(started):
            break
        log(f"Starting {name}")
        try:
            function(records, state, started)
        except Exception as exc:
            write_records(records)
            save_state(state)
            log(f"ERROR in {name}: {type(exc).__name__}: {exc}")
            raise
    write_records(records)
    save_state(state)
    log(f"Finished this run. Total unique records: {len(records)}")
    log(f"Source completion status: {state['completed']}")


if __name__ == "__main__":
    main()
