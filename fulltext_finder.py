#!/usr/bin/env python3
"""Retrospective open-access full-text finder, separate from metadata collection."""
import csv, gzip, json, os, time, hashlib
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
import requests
from requests.exceptions import RequestException

DATA = Path("data")
DATA.mkdir(exist_ok=True)
STUDIES_DIR = DATA / "studies"
CSV_PATH = DATA / "studies.csv"
QUEUE_PATH = DATA / "pdf_queue.jsonl"
STATE_PATH = DATA / "fulltext_finder_state.json"
LOG_PATH = DATA / "fulltext_finder.log"
PMC_CHECKED_IDS = None
PMC_DISCOVERY_PAUSED = False
MAX_RUNTIME = int(os.getenv("MAX_RUNTIME_SECONDS", "5400"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT_SECONDS", "12"))
MIN_REQUEST_INTERVAL = 0.4
LAST_REQUEST_AT = 0.0
FIELDS = ["dedupe_key","source","source_id","pmid","pmcid","openalex_id","doi","title","authors","journal","year","publication_date","publication_type","abstract","categories","relevance_score","url","retrieved_utc"]
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "AI-Sports-Science-FullText-Finder/1.0"})

def utcnow():
    return datetime.now(timezone.utc).isoformat()

def log(message):
    line = f"[{utcnow()}] {message}"
    print(line, flush=True)
    with LOG_PATH.open("a", encoding="utf-8") as f:
        f.write(line + "\n")

def timed_out(start):
    return time.monotonic() - start >= MAX_RUNTIME

def paced_request():
    global LAST_REQUEST_AT
    wait = MIN_REQUEST_INTERVAL - (time.monotonic() - LAST_REQUEST_AT)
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

def request_json(url, params=None):
    last_error = None
    for attempt in range(5):
        try:
            paced_request()
            r = SESSION.get(url, params=params, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            payload = r.json()
            if not isinstance(payload, dict):
                raise ValueError("API response was not a JSON object")
            return payload
        except (RequestException, ValueError) as exc:
            last_error = exc
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            delay = retry_delay(response, attempt) if status in (429, 503) else min(30.0, 2.0 ** attempt)
            log(f"JSON retry {attempt+1}/5 {url}: {exc}; waiting {delay:.1f}s")
            if attempt < 4:
                time.sleep(delay)
    raise RuntimeError(f"JSON request failed after retries: {last_error}")

def request_text(url, params=None):
    last_error = None
    for attempt in range(5):
        try:
            paced_request()
            r = SESSION.get(url, params=params, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            return r.text
        except RequestException as exc:
            last_error = exc
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            delay = retry_delay(response, attempt) if status in (429, 503) else min(30.0, 2.0 ** attempt)
            log(f"Text/XML retry {attempt+1}/5 {url}: {exc}; waiting {delay:.1f}s")
            if attempt < 4:
                time.sleep(delay)
    raise RuntimeError(f"Text/XML request failed after retries: {last_error}")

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
    return out

def load_records():
    records = {}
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

def load_state():
    if not STATE_PATH.exists():
        return {"version": 1, "cursor": "", "completed": False}
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        state.setdefault("cursor", "")
        state.setdefault("completed", False)
        return state
    except Exception as exc:
        log(f"Finder state invalid; restarting from beginning: {exc}")
        return {"version": 1, "cursor": "", "completed": False}

def save_state(state):
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE_PATH)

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

def discover_pmc_fulltext_batch(records, state, limit=1500, started=None):
    """Resumable retrospective search across all existing PMID/PMCID/DOI records."""
    if state.get("completed"):
        return
    cursor = state.get("cursor", "")
    candidates = sorted(
        (key, row) for key, row in records.items()
        if key > cursor and any((row.get(field) or "").strip() for field in ("pmcid", "pmid", "doi"))
    )
    processed = 0
    for key, row in candidates:
        if processed >= limit or (started is not None and timed_out(started)):
            break
        result = discover_pmc_fulltext(row)
        if result == "error":
            save_state(state)
            log(f"Full-text discovery paused at {key}; it will be retried next run.")
            return
        state["cursor"] = key
        processed += 1
        save_state(state)
    if len(candidates) <= processed:
        state["completed"] = True
        save_state(state)
        log("Retrospective full-text discovery completed for existing records.")
    else:
        log(f"Retrospective full-text checkpoint: {processed} records checked this run; more remain.")


def main():
    started = time.monotonic()
    records = load_records()
    state = load_state()
    log(f"Start. Existing records={len(records)}; cursor={state.get('cursor')!r}; max runtime={MAX_RUNTIME}s")
    discover_pmc_fulltext_batch(records, state, limit=int(os.getenv("LOOKUPS_PER_RUN", "1500")), started=started)
    log(f"Run finished. cursor={state.get('cursor')!r}; completed={state.get('completed', False)}")

if __name__ == "__main__":
    main()
