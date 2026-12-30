#!/usr/bin/env python3
"""AI Sports Science metadata collector.
Sources: PubMed, Europe PMC and OpenAlex.
Runs in short resumable batches; stores metadata and an OA-PDF processing queue.
"""
import csv, gzip, json, os, time, hashlib
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

import requests
from requests.exceptions import RequestException

DATA = Path("data")
DATA.mkdir(exist_ok=True)
# Legacy CSV is intentionally retained as a read-only backup during migration.
CSV_PATH = DATA / "studies.csv"
STUDIES_DIR = DATA / "studies"
STUDIES_DIR.mkdir(exist_ok=True)
MIGRATION_MARKER = STUDIES_DIR / ".migration_complete"
DIRTY_PARTITIONS = set()
MIGRATION_NEEDED = CSV_PATH.exists() and not MIGRATION_MARKER.exists()
STATE_PATH = DATA / "collector_state.json"
LOG_PATH = DATA / "collector.log"
QUEUE_PATH = DATA / "pdf_queue.jsonl"
PMC_CHECKED_IDS = None
PMC_DISCOVERY_PAUSED = False

MAX_RUNTIME = int(os.getenv("MAX_RUNTIME_SECONDS", "17400"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT_SECONDS", "12"))
BATCH_SIZE = 100
PUBMED_WINDOW_LIMIT = 9000
START_DATE = date(1800, 1, 1)

QUERY_WORDS = (
    'tendon OR tendons OR ligament OR ligaments OR muscle OR muscular OR '
    'myofibril OR hypertrophy OR bone OR skeletal OR osteogenesis OR '
    'neuromuscular OR neural OR biomechanics OR "motor control" OR strength OR '
    '"resistance training" OR power OR explosiveness OR endurance OR '
    '"exercise physiology" OR "sports science" OR rehabilitation OR recovery OR '
    'nutrition OR metabolism OR fatigue OR adaptation'
)
COMMON_QUERY = (
    f'({QUERY_WORDS}) AND '
    '(training OR exercise OR adaptation OR performance OR physiology OR '
    'biomechanics OR loading OR recovery OR health)'
)

FIELDS = [
    "dedupe_key", "source", "source_id", "pmid", "pmcid", "openalex_id",
    "doi", "title", "authors", "journal", "year", "publication_date",
    "publication_type", "abstract", "categories", "relevance_score",
    "url", "retrieved_utc"
]

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "AI-Sports-Science/3.0 (research metadata collector; configure contact email)"
})

def utcnow():
    return datetime.now(timezone.utc).isoformat()

def log(message):
    line = f"[{utcnow()}] {message}"
    print(line, flush=True)
    with LOG_PATH.open("a", encoding="utf-8") as f:
        f.write(line + "\n")

def default_state():
    return {
        "version": 3,
        "pubmed_windows": None,
        "pubmed_window_index": 0,
        "pubmed_retstart": 0,
        "epmc_cursor": "*",
        "openalex_cursor": "*",
        "completed": {"pubmed": False, "europe_pmc": False, "openalex": False}
    }

def load_state():
    if not STATE_PATH.exists():
        return default_state()
    try:
        old = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        state = default_state()
        state.update(old)
        state.setdefault("completed", {})
        for name in ("pubmed", "europe_pmc", "openalex"):
            state["completed"].setdefault(name, False)
        if state.get("version", 0) < 3:
            # Old cursor semantics are not assumed safe.
            state["pubmed_windows"] = None
            state["pubmed_window_index"] = 0
            state["pubmed_retstart"] = 0
            state["completed"]["pubmed"] = False
            state["version"] = 3
        return state
    except Exception as exc:
        log(f"State file invalid; starting fresh: {exc}")
        return default_state()

def save_state(state):
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE_PATH)

def timed_out(start):
    return time.monotonic() - start >= MAX_RUNTIME

LAST_REQUEST_AT = 0.0
MIN_REQUEST_INTERVAL = 0.4  # Conservative global pacing: at most 2.5 requests/second.

def paced_request():
    global LAST_REQUEST_AT
    now = time.monotonic()
    wait = MIN_REQUEST_INTERVAL - (now - LAST_REQUEST_AT)
    if wait > 0:
        time.sleep(wait)
    LAST_REQUEST_AT = time.monotonic()

def retry_delay(response, attempt):
    retry_after = response.headers.get("Retry-After") if response is not None else None
    if retry_after:
        try:
            return min(120.0, max(1.0, float(retry_after)))
        except ValueError:
            pass
    return min(90.0, 5.0 * (2 ** attempt))

def request_json(url, params=None, method="GET", data=None):
    last_error = None
    for attempt in range(5):
        try:
            paced_request()
            timeout = min(REQUEST_TIMEOUT, max(3, MAX_RUNTIME - 5))
            if method == "POST":
                r = SESSION.post(url, params=params, data=data, timeout=timeout)
            else:
                r = SESSION.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            payload = r.json()
            if not isinstance(payload, dict):
                raise ValueError("API response was not a JSON object")
            return payload
        except (RequestException, ValueError) as exc:
            last_error = exc
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            delay = retry_delay(response, attempt) if status == 429 or status == 503 else min(30.0, 2.0 ** attempt)
            log(f"API retry {attempt+1}/5 {url}: {type(exc).__name__}: {exc}; waiting {delay:.1f}s")
            if attempt < 4:
                time.sleep(delay)
    raise RuntimeError(f"API request failed after retries: {last_error}")

def request_text(url, params=None):
    """GET text/XML resources with pacing and retry handling."""
    last = None
    for attempt in range(5):
        try:
            paced_request()
            r = SESSION.get(url, params=params, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            return r.text
        except RequestException as exc:
            last = exc
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            delay = retry_delay(response, attempt) if status in (429, 503) else min(30.0, 2.0 ** attempt)
            log(f"Text/XML retry {attempt+1}/5 {url}: {exc}; waiting {delay:.1f}s")
            if attempt < 4:
                time.sleep(delay)
    raise RuntimeError(f"Text/XML request failed after retries: {last}")

def request_bytes(url, data):
    last = None
    for attempt in range(5):
        try:
            paced_request()
            r = SESSION.post(url, data=data, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            return r.content
        except RequestException as exc:
            last = exc
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            delay = retry_delay(response, attempt) if status == 429 or status == 503 else min(30.0, 2.0 ** attempt)
            log(f"Download retry {attempt+1}/5: {exc}; waiting {delay:.1f}s")
            if attempt < 4:
                time.sleep(delay)
    raise RuntimeError(f"Download failed after retries: {last}")

def classify(title, abstract, pubtype=""):
    t = f"{title} {abstract} {pubtype}".lower()
    groups = {
        "muscle": ("muscle", "myofibr", "hypertrophy", "atrophy", "muscular"),
        "tendons_ligaments": ("tendon", "tendin", "ligament", "enthesis"),
        "bones": ("bone", "osteogenesis", "osteocyte", "skeletal"),
        "nervous_system": ("neuromuscular", "motor unit", "motor control", "neural", "emg"),
        "biomechanics": ("biomechan", "kinematic", "kinetic", "force plate", "motion capture"),
        "strength_power": ("strength", "resistance training", "power", "explosive", "weightlifting"),
        "endurance": ("endurance", "aerobic", "anaerobic", "vo2", "cardiorespiratory"),
        "training_recovery": ("training", "periodization", "recovery", "fatigue", "loading"),
        "nutrition_metabolism": ("nutrition", "protein", "glycogen", "metabolism", "energy availability"),
        "rehabilitation_injury": ("rehabilitation", "injury", "return to sport", "pain")
    }
    found = [k for k, words in groups.items() if any(w in t for w in words)]
    return ";".join(found) if found else "unclassified"

def score(title, abstract):
    t = f"{title} {abstract}".lower()
    words = ("training", "exercise", "strength", "muscle", "tendon", "bone",
             "biomechan", "performance", "adaptation", "power", "neuromuscular", "recovery")
    return round(100 * sum(w in t for w in words) / len(words))

def doi_clean(value):
    return (value or "").strip().lower().replace("https://doi.org/", "").replace("http://doi.org/", "")

def key_for(row):
    doi = doi_clean(row.get("doi"))
    if doi:
        return "doi:" + doi
    if row.get("pmid"):
        return "pmid:" + str(row["pmid"])
    if row.get("pmcid"):
        return "pmcid:" + str(row["pmcid"])
    sid = row.get("source_id")
    return f'{row.get("source","unknown")}:{sid}' if sid else ""

def normalize(row):
    out = {k: row.get(k, "") or "" for k in FIELDS}
    out["doi"] = doi_clean(out["doi"])
    out["dedupe_key"] = out["dedupe_key"] or key_for(out)
    if not out["categories"]:
        out["categories"] = classify(out["title"], out["abstract"], out["publication_type"])
    if not out["relevance_score"]:
        out["relevance_score"] = score(out["title"], out["abstract"])
    return out

def partition_for(row):
    raw_year = str(row.get("year", "") or "").strip()
    try:
        year = int(raw_year[:4])
        if year < 0 or year > 9999:
            raise ValueError
        start = (year // 5) * 5
        return f"{start:04d}-{start + 4:04d}"
    except (TypeError, ValueError):
        return "unknown"

def load_records():
    records = {}
    # Load the new compressed partitions first. The legacy CSV is only a
    # fallback for keys not yet present in the partitioned store.
    for path in sorted(STUDIES_DIR.glob("*.csv.gz")):
        with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
            for raw in csv.DictReader(f):
                row = normalize(raw)
                if row["dedupe_key"]:
                    records[row["dedupe_key"]] = row
    if CSV_PATH.exists():
        with CSV_PATH.open(encoding="utf-8-sig", newline="") as f:
            for raw in csv.DictReader(f):
                row = normalize(raw)
                if row["dedupe_key"] and row["dedupe_key"] not in records:
                    records[row["dedupe_key"]] = row
    return records

def upsert(records, row):
    row = normalize(row)
    k = key_for(row)
    if not k:
        return
    row["dedupe_key"] = k
    if k in records:
        old = records[k]
        DIRTY_PARTITIONS.add(partition_for(old))
        for field in FIELDS:
            if not row.get(field):
                row[field] = old.get(field, "")
        sources = set(filter(None, (old.get("source", "") + ";" + row.get("source", "")).split(";")))
        row["source"] = ";".join(sorted(sources))
    records[k] = row
    DIRTY_PARTITIONS.add(partition_for(row))

def write_records(records):
    global MIGRATION_NEEDED
    if MIGRATION_NEEDED:
        DIRTY_PARTITIONS.update(partition_for(row) for row in records.values())
    if not DIRTY_PARTITIONS:
        return
    grouped = {}
    for row in records.values():
        partition = partition_for(row)
        if partition in DIRTY_PARTITIONS:
            grouped.setdefault(partition, []).append(row)
    for partition in sorted(DIRTY_PARTITIONS):
        path = STUDIES_DIR / f"{partition}.csv.gz"
        tmp = path.with_suffix(path.suffix + ".tmp")
        rows = grouped.get(partition, [])
        with gzip.open(tmp, "wt", encoding="utf-8", newline="", compresslevel=6) as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        tmp.replace(path)
    DIRTY_PARTITIONS.clear()
    if MIGRATION_NEEDED:
        MIGRATION_MARKER.write_text("Legacy CSV migrated to compressed 5-year partitions.\\n", encoding="utf-8")
    MIGRATION_NEEDED = False

def pmc_discovery_known(pmcid):
    """Skip queued/completed items and recent negative lookups; retry old negatives."""
    global PMC_CHECKED_IDS
    if PMC_CHECKED_IDS is None:
        PMC_CHECKED_IDS = set()
        cutoff = datetime.now(timezone.utc) - timedelta(days=30)
        if QUEUE_PATH.exists():
            with QUEUE_PATH.open("r", encoding="utf-8") as f:
                for line in f:
                    try:
                        item = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    existing_id = str(item.get("id") or item.get("pmcid") or "")
                    if not existing_id:
                        continue
                    status = item.get("status", "")
                    if status in ("pending", "processing", "completed", "downloading"):
                        PMC_CHECKED_IDS.add(existing_id)
                    elif status in ("unavailable", "not_in_dataset", "no_reusable_file", "retracted"):
                        try:
                            checked = datetime.fromisoformat(
                                (item.get("checked_utc") or "").replace("Z", "+00:00")
                            )
                            if checked.tzinfo is None:
                                checked = checked.replace(tzinfo=timezone.utc)
                            if checked >= cutoff:
                                PMC_CHECKED_IDS.add(existing_id)
                        except (TypeError, ValueError):
                            pass
    return str(pmcid) in PMC_CHECKED_IDS

def record_pmc_unavailable(row, reason="not_in_dataset"):
    """Record a confirmed negative lookup for the article's best available identifier."""
    QUEUE_PATH.touch(exist_ok=True)
    item_id = (row.get("pmcid") or row.get("pmid") or row.get("doi") or "").strip()
    if not item_id or pmc_discovery_known(item_id):
        return
    item = {
        "id": item_id, "pmid": row.get("pmid", ""), "pmcid": row.get("pmcid", ""),
        "doi": row.get("doi", ""), "title": row.get("title", ""),
        "source_url": row.get("url", ""), "status": reason,
        "attempts": 0, "checked_utc": utcnow()
    }
    with QUEUE_PATH.open("a", encoding="utf-8") as f:
        f.write(json.dumps(item, ensure_ascii=False) + "\\n")
    PMC_CHECKED_IDS.add(item_id)

def queue_pdf(row, pdf_url="", license_name="", text_url=""):
    """Queue an authorized PMC Cloud PDF, or its plain-text full-text fallback."""
    download_url = pdf_url or text_url
    if not download_url or not download_url.startswith("https://"):
        return False
    QUEUE_PATH.touch(exist_ok=True)
    item_id = row.get("pmcid") or row.get("pmid") or row.get("doi") or hashlib.sha1(download_url.encode()).hexdigest()
    if pmc_discovery_known(item_id):
        return False
    item = {
        "id": item_id, "pmid": row.get("pmid", ""), "pmcid": row.get("pmcid", ""),
        "doi": row.get("doi", ""), "title": row.get("title", ""),
        "source_url": row.get("url", ""), "pdf_url": pdf_url or "",
        "text_url": text_url or "", "download_url": download_url,
        "file_type": "pdf" if pdf_url else "text", "license": license_name or "",
        "status": "pending", "attempts": 0, "queued_utc": utcnow()
    }
    with QUEUE_PATH.open("a", encoding="utf-8") as f:
        f.write(json.dumps(item, ensure_ascii=False) + "\n")
    PMC_CHECKED_IDS.add(str(item_id))
    log(f"PMC full text queued: {item_id}; type={item['file_type']}")
    return True

def discover_pmc_fulltext(row):
    """Find reusable full text via PMC Cloud, then Europe PMC OA links/XML."""
    global PMC_DISCOVERY_PAUSED
    pmcid = (row.get("pmcid") or "").strip().upper()
    pmid = (row.get("pmid") or "").strip()
    doi = (row.get("doi") or "").strip()
    item_id = pmcid or pmid or doi
    if not item_id:
        return "not_found"
    if pmc_discovery_known(item_id):
        return "already_checked"

    base = "https://pmc-oa-opendata.s3.amazonaws.com/"
    found_metadata = False

    # First source: official PMC Cloud dataset, where a PMCID exists.
    if pmcid.startswith("PMC") and pmcid[3:].isdigit():
        def list_keys(prefix):
            xml = request_text(base, {"list-type": "2", "prefix": prefix})
            root = ET.fromstring(xml)
            return [node.text for node in root.findall(".//{*}Key") if node.text]

        def version_number(key):
            filename = key.rsplit("/", 1)[-1]
            try:
                return int(filename[len(pmcid) + 1:-5])
            except (ValueError, IndexError):
                return 0

        try:
            keys = list_keys(f"metadata/{pmcid}.")
            metadata_keys = [
                key for key in keys
                if key.rsplit("/", 1)[-1].startswith(pmcid + ".") and key.endswith(".json")
            ]
            if not metadata_keys:
                keys = list_keys(f"{pmcid}.")
                metadata_keys = [
                    key for key in keys
                    if key.rsplit("/", 1)[-1].startswith(pmcid + ".") and key.endswith(".json")
                ]
            for key in sorted(metadata_keys, key=version_number, reverse=True):
                metadata = request_json(base + key)
                found_metadata = True
                if str(metadata.get("is_retracted", "")).lower() in ("yes", "true", "1"):
                    continue
                pdf_url = metadata.get("pdf_url") or ""
                text_url = metadata.get("text_url") or ""
                license_name = metadata.get("license_code") or ""
                if pdf_url or text_url:
                    if queue_pdf(row, pdf_url, license_name, text_url):
                        return "queued"
                    return "already_checked"
        except Exception as exc:
            # Do not let a temporary PMC Cloud outage prevent a Europe PMC fallback.
            log(f"PMC Cloud lookup failed for {pmcid}: {type(exc).__name__}: {exc}; trying Europe PMC.")

    # Second source: Europe PMC core record exposes fullTextUrlList.
    # Only links explicitly marked Open Access are eligible for automated download.
    try:
        epmc_query = ""
        if pmid:
            epmc_query = f"EXT_ID:{pmid} AND SRC:MED"
        elif doi:
            epmc_query = f'DOI:"{doi}"'
        if epmc_query:
            data = request_json(
                "https://www.ebi.ac.uk/europepmc/webservices/rest/search",
                {"query": epmc_query, "format": "json", "resultType": "core", "pageSize": 5}
            )
            results = (data.get("resultList") or {}).get("result") or []
            for article in results:
                if pmid and str(article.get("pmid") or "") != pmid:
                    continue
                article_doi = (article.get("doi") or "").lower()
                if doi and article_doi and article_doi != doi.lower():
                    continue
                links = (article.get("fullTextUrlList") or {}).get("fullTextUrl") or []
                if isinstance(links, dict):
                    links = [links]
                oa_links = [
                    link for link in links
                    if str(link.get("availabilityCode") or "").upper() == "OA"
                    and (link.get("url") or "").startswith("https://")
                ]
                # Prefer a direct PDF. HTML publisher pages are deliberately not scraped.
                pdf_link = next(
                    (link for link in oa_links
                     if str(link.get("documentStyle") or "").lower() == "pdf"),
                    None
                )
                if pdf_link:
                    if queue_pdf(row, pdf_link["url"], article.get("license") or "OA", ""):
                        return "queued"
                    return "already_checked"

                # Europe PMC's own fullTextXML endpoint is a reusable OA source for PMCIDs.
                epmc_pmcid = (article.get("pmcid") or pmcid).strip()
                is_open_access = str(article.get("isOpenAccess") or "").upper() in ("Y", "YES", "TRUE", "1")
                if is_open_access and epmc_pmcid.startswith("PMC") and epmc_pmcid[3:].isdigit():
                    xml_url = f"https://www.ebi.ac.uk/europepmc/webservices/rest/{epmc_pmcid}/fullTextXML"
                    if queue_pdf(row, "", article.get("license") or "OA", xml_url):
                        return "queued"
                    return "already_checked"

        # No OA full-text route found after a successful provider lookup.
        record_pmc_unavailable(row, "no_reusable_file" if found_metadata else "not_in_dataset")
        log(f"No reusable OA PDF/XML found for {item_id} in PMC Cloud or Europe PMC.")
        return "not_found"
    except Exception as exc:
        PMC_DISCOVERY_PAUSED = True
        log(f"Europe PMC full-text lookup failed for {item_id}: {type(exc).__name__}: {exc}")
        log("Full-text discovery paused for this collector run; it will retry next run.")
        return "error"

def discover_pmc_fulltext_batch(records, state, limit=20):
    """Resumable retrospective search across all existing PMID/PMCID/DOI records."""
    if state.get("pdf_discovery_completed"):
        return
    cursor = state.get("pdf_discovery_cursor", "")
    candidates = sorted(
        (key, row) for key, row in records.items()
        if key > cursor and any((row.get(field) or "").strip() for field in ("pmcid", "pmid", "doi"))
    )
    processed = 0
    for key, row in candidates:
        if processed >= limit:
            break
        result = discover_pmc_fulltext(row)
        if result == "error":
            save_state(state)
            log(f"Full-text discovery paused at {key}; it will be retried next run.")
            return
        state["pdf_discovery_cursor"] = key
        processed += 1
        save_state(state)
    if len(candidates) <= processed:
        state["pdf_discovery_completed"] = True
        save_state(state)
        log("Retrospective full-text discovery completed for existing records.")
    else:
        log(f"Retrospective full-text checkpoint: {processed} records checked this run; {len(candidates)-processed} remain in this range.")

def discover_pmc_fulltext_batch(records, state, limit=20):
    """Resumable backfill for PMCID records collected before PDF discovery was connected."""
    if state.get("pdf_discovery_completed"):
        return
    cursor = state.get("pdf_discovery_cursor", "")
    candidates = sorted((key, row) for key, row in records.items()
                        if key > cursor and (row.get("pmcid") or "").strip())
    processed = 0
    for key, row in candidates:
        if processed >= limit:
            break
        result = discover_pmc_fulltext(row)
        if result == "error":
            save_state(state)
            log(f"PMC discovery paused at {key}; it will be retried next run.")
            return
        state["pdf_discovery_cursor"] = key
        processed += 1
        save_state(state)
    if len(candidates) <= processed:
        state["pdf_discovery_completed"] = True
        save_state(state)
        log("PMC full-text backfill completed for existing records.")
    else:
        log(f"PMC full-text backfill checkpoint: {processed} records checked this run.")

def pubmed_windows():
    today = date.today()
    windows = []
    cur = START_DATE
    while cur <= today:
        nxt = date(cur.year + (cur.month == 12), 1 if cur.month == 12 else cur.month + 1, 1)
        end = min(nxt - timedelta(days=1), today)
        windows.append({"start": cur.isoformat(), "end": end.isoformat()})
        cur = nxt
    return windows

def pubmed_history_search(term):
    """Create a fresh NCBI History session for a query and return its count/key."""
    data = request_json(
        "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
        {"db":"pubmed","term":term,"retmax":0,"retmode":"json","usehistory":"y","sort":"pub date"}
    )
    result = data.get("esearchresult")
    if not isinstance(result, dict) or "count" not in result:
        raise RuntimeError(f"PubMed response missing esearchresult.count: {str(data)[:800]}")
    try:
        count = int(result["count"])
    except (TypeError, ValueError):
        raise RuntimeError(f"PubMed returned invalid count: {result.get('count')!r}")
    if count and (not result.get("webenv") or not result.get("querykey")):
        raise RuntimeError("PubMed did not return WebEnv/querykey for History retrieval.")
    return count, result.get("webenv"), result.get("querykey")

def parse_pubmed(xml):
    root = ET.fromstring(xml)
    rows = []
    for art in root.findall(".//PubmedArticle"):
        def get(path):
            n = art.find(path)
            return "".join(n.itertext()).strip() if n is not None else ""
        pmid = get(".//PMID")
        if not pmid:
            continue
        doi = ""
        pmcid = ""
        for aid in art.findall(".//ArticleId"):
            if aid.get("IdType") == "doi":
                doi = aid.text or ""
            elif aid.get("IdType") == "pmc":
                pmcid = aid.text or ""
        abstract = " ".join("".join(n.itertext()).strip() for n in art.findall(".//Abstract/AbstractText"))
        year = get(".//PubDate/Year")
        medline = get(".//PubDate/MedlineDate")
        if not year and medline:
            year = medline[:4]
        pubtypes = ";".join((n.text or "") for n in art.findall(".//PublicationTypeList/PublicationType"))
        rows.append({
            "source":"PubMed","source_id":pmid,"pmid":pmid,"pmcid":pmcid,"doi":doi,
            "title":get(".//ArticleTitle"),"authors":"",
            "journal":get(".//Journal/Title"),"year":year,
            "publication_date":year,"publication_type":pubtypes,"abstract":abstract,
            "categories":classify(get(".//ArticleTitle"),abstract,pubtypes),
            "relevance_score":score(get(".//ArticleTitle"),abstract),
            "url":f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/","retrieved_utc":utcnow()
        })
    return rows

def run_pubmed(records, state, started):
    if state["completed"]["pubmed"]:
        return
    if not isinstance(state.get("pubmed_windows"), list):
        state["pubmed_windows"] = pubmed_windows()
        state["pubmed_window_index"] = 0
        state["pubmed_retstart"] = 0
        save_state(state)

    base = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
    active_window_index = None
    history = None

    while not timed_out(started):
        idx = int(state.get("pubmed_window_index", 0))
        windows = state["pubmed_windows"]
        if idx >= len(windows):
            state["completed"]["pubmed"] = True
            save_state(state)
            log("PubMed historical sweep completed.")
            return

        w = windows[idx]
        term = f'({COMMON_QUERY}) AND ("{w["start"]}"[Date - Publication] : "{w["end"]}"[Date - Publication])'
        if "uid_start" in w and "uid_end" in w:
            term += f' AND ("{w["uid_start"]}"[UID] : "{w["uid_end"]}"[UID])'
        offset = int(state.get("pubmed_retstart", 0))

        # History sessions expire, so create a fresh one on each window/run.
        # The saved offset allows a restarted workflow to resume the same window.
        if active_window_index != idx or history is None:
            count, webenv, querykey = pubmed_history_search(term)
            history = (count, webenv, querykey)
            active_window_index = idx
            log(f"PubMed window {w['start']}..{w['end']}: {count} results; resuming at {offset}.")

        count, webenv, querykey = history

        # E-Utilities limits one History search to 10,000 retrievable
        # records. Publication dates alone cannot split old records because
        # year-only citations are indexed as January 1. Partition dense
        # windows by PubMed UID ranges instead.
        if count > PUBMED_WINDOW_LIMIT:
            if "uid_start" not in w or "uid_end" not in w:
                w["uid_start"] = 1
                w["uid_end"] = 999999999
                state["pubmed_windows"] = windows
                state["pubmed_retstart"] = 0
                save_state(state)
                log(
                    f"PubMed window {w['start']}..{w['end']} has {count} results; "
                    "enabling UID-range partitioning."
                )
                history = None
                active_window_index = None
                continue

            uid_start = int(w["uid_start"])
            uid_end = int(w["uid_end"])
            if uid_start >= uid_end:
                raise RuntimeError(
                    f"PubMed UID range {uid_start}..{uid_end} still has "
                    f"{count} results; cannot split further."
                )
            midpoint = (uid_start + uid_end) // 2
            left = {**w, "uid_start": uid_start, "uid_end": midpoint}
            right = {**w, "uid_start": midpoint + 1, "uid_end": uid_end}
            windows[idx:idx + 1] = [left, right]
            state["pubmed_windows"] = windows
            state["pubmed_window_index"] = idx
            state["pubmed_retstart"] = 0
            save_state(state)
            log(
                f"PubMed UID range {uid_start}..{uid_end} has {count} results "
                f"(limit {PUBMED_WINDOW_LIMIT}); split at {midpoint}."
            )
            history = None
            active_window_index = None
            continue

        if count == 0 or offset >= count:
            state["pubmed_window_index"] = idx + 1
            state["pubmed_retstart"] = 0
            save_state(state)
            history = None
            active_window_index = None
            continue

        n = min(BATCH_SIZE, count - offset)
        xml = request_bytes(base + "efetch.fcgi", {
            "db":"pubmed",
            "query_key":querykey,
            "WebEnv":webenv,
            "retstart":offset,
            "retmax":n,
            "retmode":"xml"
        })
        rows = parse_pubmed(xml)
        if not rows:
            raise RuntimeError(
                f"PubMed EFetch returned no articles for {w['start']}..{w['end']} "
                f"at offset {offset} (expected up to {n}); checkpoint preserved."
            )
        for row in rows:
            upsert(records, row)
            if row.get("pmcid"):
                discover_pmc_fulltext(row)

        # Advance by the requested page size, not the number of unique CSV rows:
        # duplicates are valid search hits and must not stall the pagination.
        state["pubmed_retstart"] = offset + n
        if state["pubmed_retstart"] >= count:
            state["pubmed_window_index"] = idx + 1
            state["pubmed_retstart"] = 0
            history = None
            active_window_index = None

        write_records(records)
        save_state(state)
        log(
            f"PubMed {w['start']}..{w['end']}: "
            f"{min(offset+n,count)}/{count}; batch={len(rows)}; unique={len(records)}"
        )

    write_records(records)
    save_state(state)
    log("PubMed paused at safe checkpoint.")

def run_epmc(records,state,started):
    if state["completed"]["europe_pmc"]:
        return
    url = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
    cursor = state.get("epmc_cursor") or "*"
    while not timed_out(started):
        data = request_json(url, {
            "query":COMMON_QUERY,"format":"json","pageSize":100,
            "cursorMark":cursor,"resultType":"core","sort":"FIRST_PDATE asc"
        })
        results = (data.get("resultList") or {}).get("result") or []
        if not results:
            state["completed"]["europe_pmc"] = True
            save_state(state); log("Europe PMC completed."); return
        for item in results:
            pmid=item.get("pmid",""); pmcid=item.get("pmcid",""); doi=item.get("doi","")
            sid=pmid or pmcid or doi or item.get("id","")
            if not sid: continue
            title=item.get("title") or ""; abstract=item.get("abstractText") or ""
            types=item.get("pubTypeList",{}).get("pubType",[]) or []
            if isinstance(types,str): types=[types]
            pdate=item.get("firstPublicationDate") or ""
            row={
                "source":"Europe PMC","source_id":sid,"pmid":pmid,"pmcid":pmcid,"doi":doi,
                "title":title,"authors":item.get("authorString",""),
                "journal":item.get("journalTitle",""),"year":pdate[:4],
                "publication_date":pdate,"publication_type":";".join(types),
                "abstract":abstract,"categories":classify(title,abstract,";".join(types)),
                "relevance_score":score(title,abstract),
                "url":f"https://europepmc.org/article/MED/{pmid}" if pmid else
                      (f"https://europepmc.org/article/PMC/{pmcid}" if pmcid else ""),
                "retrieved_utc":utcnow()
            }
            upsert(records,row)
        next_cursor=data.get("nextCursorMark")
        if not next_cursor or next_cursor==cursor:
            state["completed"]["europe_pmc"]=True
            save_state(state); log("Europe PMC reached end of cursor results."); return
        cursor=next_cursor
        state["epmc_cursor"]=cursor
        write_records(records); save_state(state)
        log(f"Europe PMC page saved; unique={len(records)}")
    write_records(records); save_state(state)
    log("Europe PMC paused at safe checkpoint.")

def abstract_from_index(index):
    if not isinstance(index,dict): return ""
    words={}
    for word,positions in index.items():
        for p in positions:
            try: words[int(p)]=word
            except (TypeError,ValueError): pass
    return " ".join(words[p] for p in sorted(words))

def run_openalex(records,state,started):
    if state["completed"]["openalex"]: return
    url="https://api.openalex.org/works"
    cursor=state.get("openalex_cursor") or "*"
    while not timed_out(started):
        data=request_json(url,{
            "search":QUERY_WORDS,"per-page":100,"cursor":cursor,
            "select":"id,doi,title,publication_year,authorships,primary_location,abstract_inverted_index,type"
        })
        results=data.get("results") or []
        if not results:
            state["completed"]["openalex"]=True; save_state(state)
            log("OpenAlex completed."); return
        for item in results:
            title=item.get("title") or ""
            abstract=abstract_from_index(item.get("abstract_inverted_index"))
            doi=doi_clean(item.get("doi"))
            oid=item.get("id") or ""
            loc=item.get("primary_location") or {}
            src=loc.get("source") or {}
            authors=[(a.get("author") or {}).get("display_name","") for a in item.get("authorships",[])]
            upsert(records,{
                "source":"OpenAlex","source_id":oid or doi,"openalex_id":oid,"doi":doi,
                "title":title,"authors":"; ".join(a for a in authors if a),
                "journal":src.get("display_name",""),"year":item.get("publication_year") or "",
                "publication_date":str(item.get("publication_year") or ""),
                "publication_type":item.get("type") or "","abstract":abstract,
                "categories":classify(title,abstract,item.get("type") or ""),
                "relevance_score":score(title,abstract),"url":oid or (f"https://doi.org/{doi}" if doi else ""),
                "retrieved_utc":utcnow()
            })
        next_cursor=(data.get("meta") or {}).get("next_cursor")
        if not next_cursor or next_cursor==cursor:
            state["completed"]["openalex"]=True; save_state(state)
            log("OpenAlex reached end of cursor results."); return
        cursor=next_cursor; state["openalex_cursor"]=cursor
        write_records(records); save_state(state)
        log(f"OpenAlex page saved; unique={len(records)}")
    write_records(records); save_state(state)
    log("OpenAlex paused at safe checkpoint.")

def main():
    started=time.monotonic()
    records=load_records()
    state=load_state()
    log(f"Start. Existing unique records={len(records)}; max runtime={MAX_RUNTIME}s")

    # Source selection is controlled by the workflow environment. For now
    # only PubMed is enabled; Europe PMC and OpenAlex are deliberately paused.
    enabled_sources = {
        item.strip().lower()
        for item in os.getenv("ENABLED_SOURCES", "pubmed").split(",")
        if item.strip()
    }
    unknown_sources = enabled_sources - {"pubmed", "europe_pmc", "openalex"}
    if unknown_sources:
        raise RuntimeError(f"Unknown ENABLED_SOURCES values: {sorted(unknown_sources)}")
    if "pubmed" not in enabled_sources:
        log("PubMed is disabled; no configured source is available in this collector run.")
        return

    # Resumable PMC Cloud backfill; independent of paused providers.
    # Run even if the PubMed historical metadata sweep has already completed.
    if not state.get("pdf_discovery_completed"):
        discover_pmc_fulltext_batch(records, state, limit=int(os.getenv("PMC_LOOKUPS_PER_RUN", "20")))

    if state["completed"]["pubmed"]:
        log("PubMed historical sweep is already complete; no other sources are enabled.")
        return

    name, fn = "PubMed", run_pubmed
    next_source = "pubmed"

    log(f"Starting {name}")
    try:
        fn(records,state,started)
    except Exception as exc:
        # A temporary outage in one provider must not pin the collector to
        # that source forever. Preserve all checkpoints and rotate to the
        # other metadata source on the next scheduled execution.
        write_records(records)
        state["next_source"] = next_source
        state["last_source_error"] = {
            "source": name,
            "error": f"{type(exc).__name__}: {exc}",
            "recorded_utc": utcnow()
        }
        save_state(state)
        log(f"ERROR {name}: {type(exc).__name__}: {exc}")
        log(f"Source skipped for this run; next source will be {next_source}. Checkpoint preserved.")
        return

    state["next_source"] = next_source
    state.pop("last_source_error", None)
    write_records(records); save_state(state)
    log(f"Run finished. Source={name}; next={next_source}; unique records={len(records)}; complete={state['completed']}")

if __name__=="__main__":
    main()
