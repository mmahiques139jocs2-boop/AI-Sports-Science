#!/usr/bin/env python3
"""Process a small batch of legally available OA PDFs from data/pdf_queue.jsonl.
Extracts text and basic sections. It does not generate an AI scientific interpretation.
"""
import json, os, re, time, hashlib
from pathlib import Path
from datetime import datetime, timezone
import requests
import fitz  # PyMuPDF

DATA=Path("data")
QUEUE=DATA/"pdf_queue.jsonl"
OUT=DATA/"pdf_extracted"
OUT.mkdir(parents=True,exist_ok=True)
MAX_FILES=int(os.getenv("PDFS_PER_RUN","2"))
MAX_BYTES=int(os.getenv("MAX_PDF_BYTES","30000000"))
TIMEOUT=int(os.getenv("PDF_TIMEOUT_SECONDS","25"))
MAX_ATTEMPTS=3

def now():
    return datetime.now(timezone.utc).isoformat()

def stable_id(item):
    raw=item.get("pmcid") or item.get("pmid") or item.get("doi") or item.get("pdf_url","")
    return re.sub(r"[^A-Za-z0-9._-]+","_",str(raw))[:100] or hashlib.sha1(str(item).encode()).hexdigest()

def load_queue():
    if not QUEUE.exists(): return []
    items=[]
    for line in QUEUE.read_text(encoding="utf-8").splitlines():
        try:
            obj=json.loads(line)
            if isinstance(obj,dict): items.append(obj)
        except json.JSONDecodeError:
            continue
    # Keep newest state per item id.
    latest={}
    for item in items:
        latest[stable_id(item)]=item
    return list(latest.values())

def save_queue(items):
    tmp=QUEUE.with_suffix(".tmp")
    tmp.write_text("".join(json.dumps(x,ensure_ascii=False)+"\n" for x in items),encoding="utf-8")
    tmp.replace(QUEUE)

def extract(item):
    url=item.get("download_url") or item.get("pdf_url") or item.get("text_url","")
    if not url.startswith("https://"):
        raise ValueError("Full-text URL must use HTTPS")
    response=requests.get(url,timeout=TIMEOUT,headers={"User-Agent":"AI-Sports-Science-PDF-worker/1.0"})
    response.raise_for_status()
    content=response.content
    if len(content)>MAX_BYTES:
        raise ValueError(f"Full-text file exceeds size limit ({len(content)} bytes)")
    doc=None
    if content.startswith(b"%PDF"):
        doc=fitz.open(stream=content,filetype="pdf")
        pages=[page.get_text("text") for page in doc]
        file_type="pdf"
        page_count=len(doc)
    else:
        content_type=(response.headers.get("Content-Type") or "").lower()
        if item.get("file_type") != "text" and "text" not in content_type and "xml" not in content_type:
            raise ValueError("URL did not return a PDF or an explicitly queued text file")
        pages=[content.decode("utf-8",errors="replace")]
        file_type="text"
        page_count=0
    text="\\n\\n".join(pages)
    if not text.strip():
        raise ValueError("Full-text file contains no extractable text")
    title=item.get("title","")
    headings=[]
    for line in text.splitlines():
        s=line.strip()
        if 3 < len(s) < 100 and re.match(r"^(abstract|introduction|methods?|materials and methods|results|discussion|conclusion|references)\\b",s,re.I):
            headings.append(s)
    result={
        "id":stable_id(item),"pmid":item.get("pmid",""),"pmcid":item.get("pmcid",""),
        "doi":item.get("doi",""),"title":title,"source_url":item.get("source_url",""),
        "pdf_url":item.get("pdf_url",""),"text_url":item.get("text_url",""),
        "download_url":url,"file_type":file_type,"license":item.get("license",""),
        "processed_utc":now(),"page_count":page_count,
        "text_characters":len(text),"detected_headings":headings,"text":text
    }
    if doc is not None:
        doc.close()
    target=OUT/(stable_id(item)+".json")
    tmp=target.with_suffix(".tmp")
    tmp.write_text(json.dumps(result,ensure_ascii=False),encoding="utf-8")
    tmp.replace(target)

def main():
    items=load_queue()
    done=0
    for item in items:
        if item.get("status") in ("completed","unavailable") or done>=MAX_FILES:
            continue
        if item.get("attempts",0)>=MAX_ATTEMPTS:
            item["status"]="failed"
            continue
        item["status"]="processing"
        item["attempts"]=int(item.get("attempts",0))+1
        item["last_attempt_utc"]=now()
        save_queue(items)
        try:
            extract(item)
            item["status"]="completed"
            item["completed_utc"]=now()
            print("Extracted:",stable_id(item))
        except Exception as exc:
            item["status"]="pending" if item["attempts"]<MAX_ATTEMPTS else "failed"
            item["last_error"]=f"{type(exc).__name__}: {exc}"[:1000]
            print("PDF error:",stable_id(item),item["last_error"])
        save_queue(items)
        done+=1
    print(f"PDF worker finished. Processed attempts this run: {done}")

if __name__=="__main__":
    main()
