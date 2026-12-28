import csv
import json
import os
import time
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests
from requests.exceptions import RequestException

# AI Sports Science research metadata collector.
# Sources: PubMed, Europe PMC, OpenAlex.
# This collects metadata/abstracts where available; it does NOT download every PDF.

DATA = Path("data")
DATA.mkdir(parents=True, exist_ok=True)

OUT = DATA / "studies.csv"
LEGACY_FILE = DATA / "pubmed_studies.csv"
STATE_FILE = DATA / "collector_state.json"
LOG = DATA / "collector.log"

MAX_RUNTIME_SECONDS = int(os.getenv("MAX_RUNTIME_SECONDS", "18000"))
REQUEST_TIMEOUT = 90
BATCH_SIZE = 200
PUBMED_MAX_RESULTS_PER_WINDOW = 9000
SAVE_EVERY_BATCHES = 1

HEADERS = {
    "User-Agent": "AI-Sports-Science/2.1 (academic metadata collection; contact: add-your-email@example.com)"
}

QUERY_WORDS = (
    'tendon OR tendons OR ligament OR ligaments OR muscle OR muscular OR '
    'myofibril OR hypertrophy OR bone OR skeletal OR osteogenesis OR '
    'neuromuscular OR neural OR biomechanics OR "motor control" OR strength OR '
    '"resistance training" OR power OR explosiveness OR endurance OR '
    '"exercise physiology" OR "sports science" OR rehabilitation OR recovery'
)

COMMON_QUERY = (
    f'({QUERY_WORDS}) AND '
    '(training OR exercise OR adaptation OR performance OR physiology OR '
    'biomechanics OR loading OR recovery)'
)
PUBMED_QUERY = COMMON_QUERY
EPMC_QUERY = COMMON_QUERY
OPENALEX_QUERY = QUERY_WORDS

SESSION = requests.Session()
SESSION.headers.update(HEADERS)


def now():
    return datetime.now(timezone.utc).isoformat()


def log(message):
    line = f"[{now()}] {message}"
    print(line, flush=True)
    with LOG.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")


def default_state():
    return {
        "state_version": 2,
        "pubmed_windows": None,
        "pubmed_window_index": 0,
        "pubmed_retstart": 0,
        "epmc_cursor": "*",
        "openalex_cursor": "*",
        "completed": {
            "pubmed": False,
            "europe_pmc": False,
            "openalex": False,
        },
    }


def load_state():
    if not STATE_FILE.exists():
        return default_state()

    try:
        loaded = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        state = default_state()
        state.update(loaded)

        # Ensure all expected keys exist when upgrading older state files.
        state.setdefault("completed", {})
        for source in ("pubmed", "europe_pmc", "openalex"):
            state["completed"].setdefault(source, False)

        # Older collector versions used a single PubMed retstart over a
        # multi-million-result query. That offset is not safe to reuse.
        if state.get("state_version", 0) < 2 or not isinstance(
            state.get("pubmed_windows"), list
        ):
            state["state_version"] = 2
            state["pubmed_windows"] = None
            state["pubmed_window_index"] = 0
            state["pubmed_retstart"] = 0
            state["completed"]["pubmed"] = False

        return state
    except Exception as exc:
        log(f"Could not read state file; starting with a fresh state: {exc}")
        return default_state()


def save_state(state):
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)


def classify(title, abstract, pub_types=""):
    text = f"{title} {abstract} {pub_types}".lower()
    rules = {
        "muscle": [
            "muscle", "muscular", "myofibr", "hypertrophy", "atrophy",
            "sarcopenia", "muscle fiber", "muscle fibre",
        ],
        "tendons_ligaments": [
            "tendon", "tendin", "ligament", "enthesis",
        ],
        "bones": [
            "bone", "skeletal", "osteogenesis", "osteoporosis",
            "bone mineral", "osteocyte",
        ],
        "nervous_system": [
            "neuromuscular", "nervous system", "motor unit", "motor control",
            "neural", "electromyography", " emg", "corticospinal",
        ],
        "biomechanics": [
            "biomechan", "kinematic", "kinetic", "ground reaction",
            "joint moment", "motion capture", "force plate",
        ],
        "strength_power": [
            "strength", "resistance training", "power", "explosive",
            "velocity-based", "force-velocity", "weightlifting",
            "weight lifting", "maximal force",
        ],
        "endurance": [
            "endurance", "aerobic", "anaerobic", "vo2",
            "oxygen uptake", "cardiorespiratory",
        ],
        "training_recovery": [
            "training", "exercise", "periodization", "recovery",
            "fatigue", "loading", "overtraining",
        ],
        "nutrition_metabolism": [
            "nutrition", "protein", "diet", "energy availability",
            "glycogen", "metabolism", "supplement",
        ],
        "rehabilitation_injury": [
            "rehabilitation", "injury", "return to sport", "pain",
            "treatment", "clinical",
        ],
    }
    found = [
        category
        for category, terms in rules.items()
        if any(term in text for term in terms)
    ]
    return ";".join(found) if found else "unclassified"


def relevance_score(title, abstract):
    text = f"{title} {abstract}".lower()
    terms = [
        "training", "exercise", "strength", "muscle", "tendon", "bone",
        "biomechan", "performance", "adaptation", "power", "neuromuscular",
        "recovery",
    ]
    hits = sum(1 for term in terms if term in text)
    return min(100, round(100 * hits / len(terms)))


def make_key(row):
    doi = (row.get("doi") or "").strip().lower()
    doi = doi.replace("https://doi.org/", "").replace("http://doi.org/", "")
    pmid = (row.get("pmid") or "").strip()
    source_id = (row.get("source_id") or "").strip()

    if doi:
        return "doi:" + doi
    if pmid:
        return "pmid:" + pmid
    if source_id:
        return (row.get("source") or "unknown") + ":" + source_id
    return ""


FIELDS = [
    "dedupe_key", "source", "source_id", "pmid", "pmcid", "openalex_id",
    "doi", "title", "authors", "journal", "year", "publication_type",
    "abstract", "categories", "relevance_score", "url", "retrieved_utc",
]


def normalize_old_row(old_row):
    row = {field: old_row.get(field, "") or "" for field in FIELDS}
    if not row["source"]:
        row["source"] = "PubMed" if row.get("pmid") else "unknown"
    if not row["source_id"]:
        row["source_id"] = row.get("pmid") or row.get("pmcid") or row.get("doi") or ""
    if not row["categories"]:
        row["categories"] = classify(
            row.get("title", ""), row.get("abstract", ""),
            row.get("publication_type", ""),
        )
    if not row["relevance_score"]:
        row["relevance_score"] = relevance_score(
            row.get("title", ""), row.get("abstract", "")
        )
    row["dedupe_key"] = row.get("dedupe_key") or make_key(row)
    return row


def load_records():
    records = {}
    # Import both current and legacy CSVs, preserving the original PubMed library.
    for path in (OUT, LEGACY_FILE):
        if not path.exists():
            continue
        with path.open(encoding="utf-8-sig", newline="") as handle:
            for old_row in csv.DictReader(handle):
                row = normalize_old_row(old_row)
                key = row.get("dedupe_key") or make_key(row)
                if key:
                    if key in records:
                        merge_record(records[key], row)
                    else:
                        records[key] = row
    return records


def merge_record(old, new):
    # Keep useful information already collected if the incoming source is sparse.
    for field in FIELDS:
        if not new.get(field) and old.get(field):
            new[field] = old[field]

    # Combine source labels when the same work appears in multiple databases.
    sources = set(filter(None, (old.get("source", "") + ";" + new.get("source", "")).split(";")))
    new["source"] = ";".join(sorted(sources))
    return new


def upsert(records, row):
    row = normalize_old_row(row)
    key = make_key(row)
    if not key:
        return
    row["dedupe_key"] = key

    if key in records:
        records[key] = merge_record(records[key], row)
    else:
        records[key] = row


def write_records(records):
    tmp = OUT.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, extrasaction="ignore")
        writer.writeheader()
        for row in records.values():
            writer.writerow({field: row.get(field, "") for field in FIELDS})
    tmp.replace(OUT)


def timed_out(started):
    return time.monotonic() - started >= MAX_RUNTIME_SECONDS


def request_json(url, params=None, method="GET", data=None, timeout=None):
    last_error = None
    timeout = timeout or REQUEST_TIMEOUT

    for attempt in range(6):
        try:
            if method == "POST":
                response = SESSION.post(url, data=data, params=params, timeout=timeout)
            else:
                response = SESSION.get(url, params=params, timeout=timeout)

            response.raise_for_status()
            return response.json()

        except (RequestException, ValueError) as exc:
            last_error = exc
            wait = min(60, 2 ** attempt)
            log(f"Request retry {attempt + 1}/6 for {url}: {type(exc).__name__}: {exc}")
            time.sleep(wait)

    raise RuntimeError(f"Request failed after 6 attempts: {last_error}")


def request_bytes_post(url, data, timeout=120):
    last_error = None
    for attempt in range(6):
        try:
            response = SESSION.post(url, data=data, timeout=timeout)
            response.raise_for_status()
            return response.content
        except RequestException as exc:
            last_error = exc
            wait = min(60, 2 ** attempt)
            log(f"POST retry {attempt + 1}/6 for {url}: {exc}")
            time.sleep(wait)
    raise RuntimeError(f"POST failed after 6 attempts: {last_error}")


def make_initial_pubmed_windows():
    # Start with calendar months. Any month with >9,000 hits is split further.
    today = date.today()
    windows = []
    current = date(1900, 1, 1)

    while current <= today:
        if current.month == 12:
            next_month = date(current.year + 1, 1, 1)
        else:
            next_month = date(current.year, current.month + 1, 1)

        end = min(next_month - timedelta(days=1), today)
        windows.append({
            "start": current.isoformat(),
            "end": end.isoformat(),
        })
        current = next_month

    return windows


def split_pubmed_window(windows, index):
    window = windows[index]
    first = date.fromisoformat(window["start"])
    last = date.fromisoformat(window["end"])

    if first >= last:
        raise RuntimeError(
            f"PubMed date window {first} to {last} still exceeds "
            f"{PUBMED_MAX_RESULTS_PER_WINDOW} results. Narrow the search terms."
        )

    middle = first + timedelta(days=(last - first).days // 2)
    second_start = middle + timedelta(days=1)

    windows[index:index + 1] = [
        {"start": first.isoformat(), "end": middle.isoformat()},
        {"start": second_start.isoformat(), "end": last.isoformat()},
    ]


def pubmed_search_count(base, term):
    data = request_json(
        base + "esearch.fcgi",
        {
            "db": "pubmed",
            "term": term,
            "retmax": 0,
            "retmode": "json",
            "usehistory": "n",
        },
    )
    return int(data["esearchresult"]["count"])


def extract_pubmed_records(xml_content):
    root = ET.fromstring(xml_content)
    output = []

    for article in root.findall(".//PubmedArticle"):
        def txt(path):
            node = article.find(path)
            return "".join(node.itertext()).strip() if node is not None else ""

        pmid = txt(".//PMID")
        if not pmid:
            continue

        title = txt(".//ArticleTitle")
        abstract = " ".join(
            "".join(node.itertext()).strip()
            for node in article.findall(".//Abstract/AbstractText")
        )

        authors = []
        for author in article.findall(".//Author"):
            fore = author.findtext("ForeName", default="").strip()
            last = author.findtext("LastName", default="").strip()
            collective = author.findtext("CollectiveName", default="").strip()
            name = " ".join(part for part in (fore, last) if part) or collective
            if name:
                authors.append(name)

        doi = ""
        for item in article.findall(".//ArticleId"):
            if item.get("IdType") == "doi":
                doi = item.text or ""
                break

        pub_year = txt(".//PubDate/Year")
        if not pub_year:
            medline_date = txt(".//PubDate/MedlineDate")
            pub_year = medline_date[:4] if medline_date else ""

        pub_types = ";".join(
            node.text or ""
            for node in article.findall(".//PublicationTypeList/PublicationType")
        )

        output.append({
            "source": "PubMed",
            "source_id": pmid,
            "pmid": pmid,
            "doi": doi,
            "title": title,
            "authors": "; ".join(authors),
            "journal": txt(".//Journal/Title"),
            "year": pub_year,
            "publication_type": pub_types,
            "abstract": abstract,
            "categories": classify(title, abstract, pub_types),
            "relevance_score": relevance_score(title, abstract),
            "url": f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/",
            "retrieved_utc": now(),
        })

    return output


def run_pubmed(records, state, started):
    if state["completed"].get("pubmed"):
        log("PubMed already marked complete; skipping.")
        return

    base = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"

    if not isinstance(state.get("pubmed_windows"), list):
        state["pubmed_windows"] = make_initial_pubmed_windows()
        state["pubmed_window_index"] = 0
        state["pubmed_retstart"] = 0
        state["completed"]["pubmed"] = False
        save_state(state)

    windows = state["pubmed_windows"]

    while not timed_out(started):
        index = int(state.get("pubmed_window_index", 0))

        if index >= len(windows):
            state["completed"]["pubmed"] = True
            save_state(state)
            log("PubMed search completed.")
            return

        window = windows[index]
        start_date = window["start"]
        end_date = window["end"]

        term = (
            f'({PUBMED_QUERY}) AND '
            f'("{start_date}"[Date - Publication] : '
            f'"{end_date}"[Date - Publication])'
        )

        count = pubmed_search_count(base, term)

        if count > PUBMED_MAX_RESULTS_PER_WINDOW:
            split_pubmed_window(windows, index)
            state["pubmed_windows"] = windows
            state["pubmed_retstart"] = 0
            save_state(state)
            log(
                f"Split dense PubMed interval {start_date} to {end_date}; "
                f"it contained {count} results."
            )
            continue

        retstart = int(state.get("pubmed_retstart", 0))

        if retstart >= count or count == 0:
            state["pubmed_window_index"] = index + 1
            state["pubmed_retstart"] = 0
            save_state(state)
            continue

        page_size = min(BATCH_SIZE, count - retstart)
        search_data = request_json(
            base + "esearch.fcgi",
            {
                "db": "pubmed",
                "term": term,
                "retmax": page_size,
                "retstart": retstart,
                "sort": "pub date",
                "retmode": "json",
            },
        )

        ids = search_data.get("esearchresult", {}).get("idlist", [])
        if not ids:
            state["pubmed_window_index"] = index + 1
            state["pubmed_retstart"] = 0
            save_state(state)
            continue

        xml_content = request_bytes_post(
            base + "efetch.fcgi",
            {
                "db": "pubmed",
                "id": ",".join(ids),
                "retmode": "xml",
            },
        )

        batch_records = extract_pubmed_records(xml_content)
        for row in batch_records:
            upsert(records, row)

        # Advance only after successful fetch and durable local writes.
        state["pubmed_retstart"] = retstart + len(ids)
        if state["pubmed_retstart"] >= count:
            state["pubmed_window_index"] = index + 1
            state["pubmed_retstart"] = 0

        write_records(records)
        save_state(state)

        log(
            f"PubMed {start_date} to {end_date}: "
            f"{min(retstart + len(ids), count)}/{count}; "
            f"unique records: {len(records)}"
        )
        time.sleep(0.4)

    save_state(state)
    write_records(records)
    log("PubMed paused because the execution time limit was reached.")


def run_epmc(records, state, started):
    if state["completed"].get("europe_pmc"):
        log("Europe PMC already marked complete; skipping.")
        return

    cursor = state.get("epmc_cursor") or "*"
    url = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"

    while not timed_out(started):
        data = request_json(
            url,
            {
                "query": EPMC_QUERY,
                "format": "json",
                "pageSize": 1000,
                "cursorMark": cursor,
                "resultType": "core",
                "sort": "RELEVANCE",
            },
        )

        results = data.get("resultList", {}).get("result", [])
        if not results:
            state["completed"]["europe_pmc"] = True
            save_state(state)
            log("Europe PMC search completed.")
            return

        for item in results:
            title = item.get("title") or ""
            abstract = item.get("abstractText") or ""
            pmid = item.get("pmid") or ""
            doi = item.get("doi") or ""
            pmcid = item.get("pmcid") or ""
            source_id = pmid or pmcid or doi or item.get("id") or ""
            if not source_id:
                continue

            publication_types = item.get("pubTypeList", {}).get("pubType", []) or []
            if isinstance(publication_types, str):
                publication_types = [publication_types]

            first_date = item.get("firstPublicationDate") or ""
            year = first_date[:4] if len(first_date) >= 4 else ""

            if pmid:
                article_url = f"https://europepmc.org/article/MED/{pmid}"
            elif pmcid:
                article_url = f"https://europepmc.org/article/PMC/{pmcid}"
            else:
                article_url = f"https://europepmc.org/search?query=EXT_ID:{source_id}"

            upsert(records, {
                "source": "Europe PMC",
                "source_id": source_id,
                "pmid": pmid,
                "pmcid": pmcid,
                "doi": doi,
                "title": title,
                "authors": item.get("authorString") or "",
                "journal": item.get("journalTitle") or "",
                "year": year,
                "publication_type": ";".join(publication_types),
                "abstract": abstract,
                "categories": classify(title, abstract, ";".join(publication_types)),
                "relevance_score": relevance_score(title, abstract),
                "url": article_url,
                "retrieved_utc": now(),
            })

        next_cursor = data.get("nextCursorMark")
        if not next_cursor or next_cursor == cursor:
            state["completed"]["europe_pmc"] = True
            save_state(state)
            log("Europe PMC reached the end of its result set.")
            return

        cursor = next_cursor
        state["epmc_cursor"] = cursor
        write_records(records)
        save_state(state)
        log(f"Europe PMC page saved; unique records: {len(records)}")
        time.sleep(0.25)

    write_records(records)
    save_state(state)
    log("Europe PMC paused because the execution time limit was reached.")


def abstract_from_inverted_index(index):
    if not isinstance(index, dict):
        return ""

    words = {}
    for word, positions in index.items():
        for position in positions:
            try:
                words[int(position)] = word
            except (TypeError, ValueError):
                continue

    return " ".join(words[position] for position in sorted(words))


def run_openalex(records, state, started):
    if state["completed"].get("openalex"):
        log("OpenAlex already marked complete; skipping.")
        return

    cursor = state.get("openalex_cursor") or "*"
    url = "https://api.openalex.org/works"

    while not timed_out(started):
        data = request_json(
            url,
            {
                "search": OPENALEX_QUERY,
                "per-page": 200,
                "cursor": cursor,
                "select": (
                    "id,doi,title,publication_year,authorships,"
                    "primary_location,biblio,abstract_inverted_index,type"
                ),
            },
        )

        results = data.get("results", [])
        if not results:
            state["completed"]["openalex"] = True
            save_state(state)
            log("OpenAlex search completed.")
            return

        for item in results:
            title = item.get("title") or ""
            abstract = abstract_from_inverted_index(
                item.get("abstract_inverted_index")
            )
            doi = (item.get("doi") or "").replace("https://doi.org/", "")
            openalex_id = item.get("id") or ""
            source_id = openalex_id or doi
            if not source_id:
                continue

            authors = []
            for authorship in item.get("authorships", []) or []:
                author = (authorship.get("author") or {}).get("display_name")
                if author:
                    authors.append(author)

            location = item.get("primary_location") or {}
            journal_source = location.get("source") or {}
            publication_type = item.get("type") or ""

            upsert(records, {
                "source": "OpenAlex",
                "source_id": source_id,
                "openalex_id": openalex_id,
                "doi": doi,
                "title": title,
                "authors": "; ".join(authors),
                "journal": journal_source.get("display_name") or "",
                "year": item.get("publication_year") or "",
                "publication_type": publication_type,
                "abstract": abstract,
                "categories": classify(title, abstract, publication_type),
                "relevance_score": relevance_score(title, abstract),
                "url": openalex_id or (f"https://doi.org/{doi}" if doi else ""),
                "retrieved_utc": now(),
            })

        next_cursor = (data.get("meta") or {}).get("next_cursor")
        if not next_cursor or next_cursor == cursor:
            state["completed"]["openalex"] = True
            save_state(state)
            log("OpenAlex reached the end of its result set.")
            return

        cursor = next_cursor
        state["openalex_cursor"] = cursor
        write_records(records)
        save_state(state)
        log(f"OpenAlex page saved; unique records: {len(records)}")
        time.sleep(0.2)

    write_records(records)
    save_state(state)
    log("OpenAlex paused because the execution time limit was reached.")


def main():
    started = time.monotonic()
    records = load_records()
    state = load_state()

    log(f"Starting collection. Existing unique records: {len(records)}")
    log(f"Maximum runtime this run: {MAX_RUNTIME_SECONDS} seconds")

    sources = (
        ("PubMed", run_pubmed),
        ("Europe PMC", run_epmc),
        ("OpenAlex", run_openalex),
    )

    for name, function in sources:
        if timed_out(started):
            log("Runtime limit reached; remaining sources will continue next run.")
            break

        log(f"Starting {name}")
        try:
            function(records, state, started)
        except Exception as exc:
            # Preserve all completed batches before reporting failure.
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
