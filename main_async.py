import os
import sys
import io
import json
import time
import random        
import urllib3
import base64
import logging
import traceback
import requests

from tqdm import tqdm
from zoneinfo import ZoneInfo
from typing import Any, Optional
from datetime import datetime, timezone
from itertools import cycle

import pandas as pd
from azure.storage.fileshare import ShareServiceClient
from azure.storage.fileshare import ShareFileClient
from azure.identity import DefaultAzureCredential
from azure.storage.blob import ContainerSasPermissions
from azure.storage.blob.aio import ContainerClient
from azure.core.exceptions import ResourceNotFoundError
from azure.cosmos import CosmosClient, PartitionKey, exceptions

from concurrent.futures import ThreadPoolExecutor, as_completed, wait, FIRST_COMPLETED
from threading import Lock, Semaphore

# below for telemetry = MS support
from azure.monitor.opentelemetry import configure_azure_monitor
from opentelemetry import trace
from fastapi import FastAPI

from azure.identity import DefaultAzureCredential

sys.path.append(os.path.join(os.path.dirname(os.getcwd()), 'python'))

# 2/1/2026 Ramesh - logic for writing field extract as json rec for bulk import to cosmos
# 2/2/2026 Ramesh - wait 1 sec before looping for cu poll
#                 - bulk write to cosmos db
# 2/4             - pass number of records to process as parameter and print progress
#                 - print to stderr and flush = true
# 2/12            - multithreaded version
# 2/13            - Added retry logic for 429 errors with exponential backoff
# 2/25            - print doc handle on poll max error
#                 - poll_max_retries as parm, need to bump from 3
# 2/26            - add telemetry with azure-monitor-opentelemetry
#                 - use managed identity instead of API key, so multiple analyzers can handle the load
# 2/27            - comment AZURE_AI_API_KEY
# 3/1             - force a delay of 6 secs after POST before polling to address 429 on polling
# 3/1             - multi-endpoint support: AZURE_AI_ENDPOINTS env var (comma-separated)
#                   round-robin load balancing across endpoints
# 3/3             - add update_ts to record inserted to fields extracted
# 3/4             - add analyzer_id to cosmos db
# 4/2             - pass imaging api url as parm
# 4/7             - 2 parms - initial delay before polling starts, interval between poll attempts
# 4/9             - changes for part of monthly file (has 10 parts) - pass EXTRACT_PART as parm
# 4/10            - handle when claim number is not present in onbase
# 4/10            - per-endpoint HTTP sessions, per-endpoint semaphores, poll timeout, backpressure
# 4/11            - increase max_cu_concurrency: to 10 from 5 
# 4/12            - max concurrency at 20 and add jitter before analyze_binary

# Thread-safe file writing lock
file_write_lock = Lock()


class EndpointClient:
    """Per-endpoint HTTP session with isolated connection pool."""

    def __init__(self, endpoint: str, max_connections: int = 5):
        self.endpoint = endpoint
        self.session  = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=max_connections,
            pool_maxsize=max_connections
        )
        self.session.mount('https://', adapter)

    def post(self, url, **kwargs):
        return self.session.post(url, **kwargs)

    def get(self, url, **kwargs):
        return self.session.get(url, **kwargs)


class EndpointRotator:
    """Thread-safe round-robin endpoint selector."""

    def __init__(self, endpoint_clients: list):
        if not endpoint_clients:
            raise ValueError("At least one Azure AI endpoint must be provided.")
        self._cycle  = cycle(endpoint_clients)
        self._lock   = Lock()
        self.clients = endpoint_clients
        print(f"✅ EndpointRotator initialized with {len(endpoint_clients)} endpoint(s):")
        for ec in endpoint_clients:
            print(f"   • {ec.endpoint}")

    def next(self) -> "EndpointClient":
        with self._lock:
            return next(self._cycle)


def parse_endpoints(raw: str) -> list[str]:
    """Parse a comma-separated list of endpoint URLs, stripping whitespace."""
    return [ep.strip().rstrip("/") + "/" for ep in raw.split(",") if ep.strip()]


def main():

    configure_azure_monitor()

    logger = logging.getLogger(__name__)
    logger.addHandler(AzureLogHandler())
    logger.setLevel(logging.INFO)
    logger.info("✅ Container App started")

    try:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

        # ---- env vars ----
        max_records         = int(os.getenv("MAX_RECORDS",        "0"))
        max_workers         = int(os.getenv("MAX_WORKERS",        "15"))
        max_cu_concurrency  = int(os.getenv("MAX_CU_CONCURRENCY", "10"))   # CU slots per endpoint
        poll_max_retries    = int(os.getenv("POLL_MAX_RETRIES",   "3"))
        rate_limit_delay    = float(os.getenv("RATE_LIMIT_DELAY", "0.1"))
        poll_initial_delay  = float(os.getenv("POLL_INITIAL_DELAY","6.0"))
        poll_interval       = float(os.getenv("POLL_INTERVAL",    "0.5"))
        poll_timeout        = float(os.getenv("POLL_TIMEOUT",     "120.0"))  # max seconds to poll

        storage_account     = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
        storage_key         = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
        file_share_name     = os.getenv("AZURE_FILE_SHARE_NAME")
        base_dir            = os.getenv("AZURE_FILE_BASE_DIR", "dochandles")
        extract_yyyy        = os.getenv("EXTRACT_YYYY")
        extract_mm          = os.getenv("EXTRACT_MM")
        extract_part        = os.getenv("EXTRACT_PART")

        COSMOS_ENDPOINT     = os.getenv("COSMOS_ENDPOINT")
        COSMOS_KEY          = os.getenv("COSMOS_KEY")
        COSMOS_DB           = os.getenv("COSMOS_DB")

        cu_json_file_share_name = os.getenv("AZURE_CU_JSON_FILE_SHARE_NAME")
        output_dir              = os.getenv("AZURE_CU_JSON_OUTPUT_DIR", "output")
        onbase_api_host         = os.getenv("ONBASE_API_HOST", "api.saif.com")

        logging.basicConfig(level=logging.WARNING)

        # ---- Multi-endpoint support ----
        raw_endpoints = os.getenv("AZURE_AI_ENDPOINTS") or os.getenv("AZURE_AI_ENDPOINT", "")
        if not raw_endpoints:
            raise ValueError("Must set AZURE_AI_ENDPOINTS (or AZURE_AI_ENDPOINT) environment variable.")

        endpoint_list    = parse_endpoints(raw_endpoints)

        # Per-endpoint HTTP session (isolated connection pool)
        endpoint_clients = [EndpointClient(ep, max_connections=max_cu_concurrency)
                            for ep in endpoint_list]
        endpoint_rotator = EndpointRotator(endpoint_clients)

        # Per-endpoint semaphore — each endpoint allows max_cu_concurrency concurrent CU calls
        endpoint_semaphores = {ep: Semaphore(max_cu_concurrency) for ep in endpoint_list}

        API_VERSION  = "2025-11-01"
        analyzer_id  = os.getenv("AZURE_AI_ANALYZER_ID")

        print(f'!!! Parameters: YYYY={extract_yyyy}, MM={extract_mm}, PART={extract_part}, '
              f'max_records={max_records}, max_workers={max_workers}, max_cu_concurrency={max_cu_concurrency}')
        print(f'!!! Rate limit delay: {rate_limit_delay}s between OnBase calls')
        print(f'!!! Poll initial delay: {poll_initial_delay}s | Poll interval: {poll_interval}s | Poll timeout: {poll_timeout}s')
        print(f'!!! Endpoints ({len(endpoint_list)}): {endpoint_list}')
        print(f'!!! API_VERSION: {API_VERSION}')
        print(f'!!! ANALYZER_ID: {analyzer_id}')
        print(f'!!! ONBASE_API_HOST: {onbase_api_host}')

        extract_yyyy_mm = f"{int(extract_yyyy):04d}-{int(extract_mm):02d}"

        if extract_part:
            part_num         = int(extract_part)
            file_name        = f"dochandles_{extract_yyyy_mm}-{part_num}.csv"
            output_file_name = f"cosmos_extract_{extract_yyyy_mm}-{part_num}.jsonl"
        else:
            file_name        = f"dochandles_{extract_yyyy_mm}.csv"
            output_file_name = f"cosmos_extract_{extract_yyyy_mm}.jsonl"

        credential = DefaultAzureCredential()
        token      = credential.get_token("https://ai.azure.com/.default")
        print('!!! Managed Identity token acquired.')

        # ---- Azure File Share ----
        service_client  = ShareServiceClient(
            account_url=f"https://{storage_account}.file.core.windows.net",
            credential=storage_key
        )
        print('!!! Storage acct init complete')

        share_client    = service_client.get_share_client(file_share_name)
        base_dir_client = share_client.get_directory_client(base_dir)
        file_client     = base_dir_client.get_file_client(file_name)
        print(f"✅ filename {file_name}")

        cu_json_share_client = service_client.get_share_client(cu_json_file_share_name)
        cu_base_dir_client   = cu_json_share_client.get_directory_client(output_dir)

        output_file_client = cu_base_dir_client.get_file_client(output_file_name)
        delete_file_if_exists(output_file_client)

        error_file_name   = output_file_name.replace("cosmos_extract_", "error_").replace(".jsonl", "-err.jsonl")
        error_file_client = cu_base_dir_client.get_file_client(error_file_name)
        delete_file_if_exists(error_file_client)

        df = read_dochandles_to_df(file_client)
        print(df.head())

        if max_records > 0:
            df = df.head(max_records)
            print(f"Limited to {max_records} records")

        total_records = len(df)
        print(f"\n🚀 Starting multithreaded processing with {max_workers} workers for {total_records} records\n")

        processed_count = 0
        error_count     = 0

        # Backpressure: never queue more than 2x workers ahead of completion
        SUBMIT_BATCH_SIZE = max_workers * 2

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            active_futures = {}

            with tqdm(total=total_records, desc="Processing documents") as pbar:

                for idx, row in df.iterrows():

                    # Drain completed futures before submitting more if queue is full
                    while len(active_futures) >= SUBMIT_BATCH_SIZE:
                        done, _ = wait(active_futures.keys(), return_when=FIRST_COMPLETED)
                        for f in done:
                            r_idx, r_row = active_futures.pop(f)
                            try:
                                result = f.result()
                                if result['success']:
                                    processed_count += 1
                                else:
                                    error_count += 1
                                    print(f"⚠️ Document {result['document_handle']} failed: {result['error']}")
                            except Exception as exc:
                                error_count += 1
                                print(f"❌ Row {r_idx} generated exception: {exc}")
                            pbar.update(1)
                            if (processed_count + error_count) % 100 == 0:
                                print(f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] "
                                      f" ✅ Processed: {processed_count}, Errors: {error_count}")

                    future = executor.submit(
                        process_single_document,
                        row,
                        endpoint_rotator,
                        endpoint_semaphores,
                        API_VERSION,
                        analyzer_id,
                        output_file_client,
                        error_file_client,
                        rate_limit_delay,
                        poll_max_retries,
                        poll_initial_delay,
                        poll_interval,
                        poll_timeout,
                        token,
                        onbase_api_host
                    )
                    active_futures[future] = (idx, row)

                # Drain remaining futures after all rows submitted
                for f in as_completed(active_futures.keys()):
                    r_idx, r_row = active_futures[f]
                    try:
                        result = f.result()
                        if result['success']:
                            processed_count += 1
                        else:
                            error_count += 1
                            print(f"⚠️ Document {result['document_handle']} failed: {result['error']}")
                    except Exception as exc:
                        error_count += 1
                        print(f"❌ Row {r_idx} generated exception: {exc}")
                    pbar.update(1)
                    if (processed_count + error_count) % 100 == 0:
                        print(f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] "
                              f"Processed: {processed_count}, Errors: {error_count}")

        print(f"\n✅ Multithreaded processing complete!")
        print(f"   Total: {total_records} | Success: {processed_count} | Errors: {error_count}\n")

        # ---- Cosmos DB bulk upload ----
        print("About to initiate ShareFileClient for Cosmos upload")
        file_client = ShareFileClient(
            account_url=f"https://{storage_account}.file.core.windows.net",
            share_name=cu_json_file_share_name,
            file_path=f"{output_dir}/{output_file_name}",
            credential=storage_key
        )

        print(f"Downloading {output_file_name} from Azure File Share...")
        download_stream = file_client.download_file()
        file_content    = download_stream.readall().decode('utf-8')

        COSMOS_CONTAINER = 'container_input'
        client    = CosmosClient(COSMOS_ENDPOINT, COSMOS_KEY)
        database  = client.get_database_client(COSMOS_DB)
        container = database.get_container_client(COSMOS_CONTAINER)

        print("Preparing documents for Cosmos DB...")
        documents = [json.loads(line) for line in file_content.strip().splitlines() if line]
        print(f"Loaded {len(documents)} documents from file. Starting bulk insert...")

        cosmos_workers = min(10, max_workers)
        cosmos_errors  = 0

        with ThreadPoolExecutor(max_workers=cosmos_workers) as executor:
            futures = [executor.submit(upsert_document, container, doc) for doc in documents]
            with tqdm(total=len(documents), desc="Uploading to Cosmos") as pbar:
                for future in as_completed(futures):
                    try:
                        future.result()
                    except Exception:
                        cosmos_errors += 1
                    pbar.update(1)

        print(f"Bulk load complete ✅ (Errors: {cosmos_errors})")

    except Exception as e:
        print(f"❌ Fatal error in main: {e}", file=sys.stderr)
        traceback.print_exc()


def process_single_document(row, endpoint_rotator: EndpointRotator,
                             endpoint_semaphores: dict,
                             API_VERSION, analyzer_id,
                             output_file_client, error_file_client,
                             rate_limit_delay, poll_max_retries,
                             poll_initial_delay, poll_interval, poll_timeout,
                             token, onbase_api_host: str = "api.saif.com"):

    document_handle = int(row['dochandle'])   if pd.notna(row['dochandle'])   else None
    claim_number    = int(row['claimnumber']) if pd.notna(row['claimnumber']) else None

    if document_handle is None:
        error_rec = {"error": "Missing dochandle", "row": row.to_dict()}
        append_line_to_file(error_file_client, json.dumps(error_rec, ensure_ascii=False, default=str))
        return {'success': False, 'document_handle': None, 'claim_number': None, 'error': 'Missing dochandle'}

    result = {'success': False, 'document_handle': document_handle,
              'claim_number': claim_number, 'error': None}

    try:
        # OnBase fetch — no semaphore, runs freely
        #if rate_limit_delay > 0:
        #    time.sleep(rate_limit_delay)
        file_bytes = fetch_api(document_handle, onbase_api_host)

        # Pick endpoint then throttle CU calls per-endpoint
        endpoint_client = endpoint_rotator.next()
        with endpoint_semaphores[endpoint_client.endpoint]:

            # ✅ Stagger CU POSTs to avoid thundering herd across threads
            jitter = random.uniform(0, 0.5)   # 0–500 ms
            time.sleep(jitter)

            print(f"➡️ analyze binary {document_handle} via {endpoint_client.endpoint}", flush=True)
            analysis_result = analyze_binary_bytes(
                endpoint_client,
                API_VERSION,
                analyzer_id,
                file_bytes,
                document_handle,
                poll_max_retries,
                poll_initial_delay,
                poll_interval,
                poll_timeout,
                token
            )
        print(f"⬅️ analyze binary finished {document_handle}", flush=True)

        cosmos_id = (f"{claim_number}_{document_handle}"
                     if claim_number is not None else f"unknown_{document_handle}")

        fields_extracted = {
            "id":                 cosmos_id,
            "analysis_result_id": analysis_result.get("id"),
            "analyzer_id":        analyzer_id,
            "document_handle":    document_handle,
            "claim_number":       claim_number,
            "status":             analysis_result.get("status"),
            "update_ts":          datetime.now(timezone.utc).isoformat(timespec='seconds'),
            "fields": (
                analysis_result
                .get("result", {})
                .get("contents", [{}])[0]
                .get("fields", {})
            )
        }

        append_line_to_file(output_file_client, json.dumps(fields_extracted, ensure_ascii=False))
        result['success'] = True

    except Exception as e:
        result['error'] = str(e)
        print(f"⚠️ Error processing document_handle {document_handle}: {e}", file=sys.stderr)
        error_rec = {
            "document_handle": document_handle,
            "claim_number":    claim_number,
            "error":           str(e),
            "ts":              datetime.now(timezone.utc).isoformat(timespec='seconds')
        }
        append_line_to_file(error_file_client, json.dumps(error_rec, ensure_ascii=False))

    return result


def upsert_document(container, doc):
    try:
        container.upsert_item(doc)
    except exceptions.CosmosHttpResponseError as e:
        print(f"Error inserting document {doc.get('id')}: {e}")
        raise


def read_dochandles_to_df(file_client):
    download_stream = file_client.download_file()
    csv_bytes       = download_stream.readall()
    print("✅ file download successful!")
    df = pd.read_csv(io.BytesIO(csv_bytes))
    print(f"✅ Loaded {len(df)} records from Azure Files")
    return df


def fetch_api(document_handle, onbase_api_host: str = "api.saif.com"):
    doc_url = (f"https://{onbase_api_host}/ImagingAPI/v1/images/"
               f"getbydocumenthandle/{document_handle}/download/")
    response = requests.get(doc_url, verify=False,
                            headers={"Accept": "application/json"}, timeout=60)
    response.raise_for_status()
    data       = response.json()
    file_bytes = base64.b64decode(data["File"])
    return file_bytes


def analyze_binary_bytes(endpoint_client: EndpointClient,
                         API_VERSION, analyzer_id,
                         file_bytes: bytes,
                         document_handle, poll_max_retries,
                         poll_initial_delay, poll_interval,
                         poll_timeout, token):

    url    = (f"{endpoint_client.endpoint}contentunderstanding/"
              f"analyzers/{analyzer_id}:analyzeBinary")
    params = {"api-version": API_VERSION, "_overload": "analyzeBinary"}
    headers = {
        "Authorization": f"Bearer {token.token}",
        "Content-Type":  "application/json"
    }

    # POST with retry + exponential backoff for 429
    max_retries = 5
    base_delay  = 1

    for attempt in range(max_retries):
        try:
            resp = endpoint_client.post(url, params=params, headers=headers,
                                        data=file_bytes, timeout=120)
            resp.raise_for_status()
            break
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                if attempt < max_retries - 1:
                    delay       = base_delay * (2 ** attempt)
                    retry_after = e.response.headers.get('Retry-After')
                    if retry_after:
                        try:
                            delay = int(retry_after)
                        except ValueError:
                            pass
                    print(f"⚠️ 429 on POST {endpoint_client.endpoint} "
                          f"(attempt {attempt + 1}/{max_retries}). Retrying in {delay}s...",
                          file=sys.stderr, flush=True)
                    time.sleep(delay)
                else:
                    print(f"❌ 429 POST max retries exceeded on {endpoint_client.endpoint}",
                          file=sys.stderr, flush=True)
                    raise
            else:
                raise

    op_loc = resp.headers.get("Operation-Location")
    if not op_loc:
        raise RuntimeError("Missing Operation-Location header in response")

    time.sleep(poll_initial_delay)

    poll_attempt  = 0
    poll_deadline = time.monotonic() + poll_timeout     # hard deadline

    while True:
        if time.monotonic() > poll_deadline:
            raise TimeoutError(
                f"Polling timed out after {poll_timeout}s for doc handle {document_handle}"
            )
        try:
            poll = endpoint_client.get(op_loc, headers=headers, timeout=30)
            poll.raise_for_status()
            poll_attempt = 0

            data           = poll.json()
            analyze_status = data.get("status")

            if analyze_status in ("Succeeded", "Failed", "Cancelled"):
                break
            time.sleep(poll_interval)

        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                if poll_attempt < poll_max_retries:
                    delay       = 2 * (2 ** poll_attempt)
                    retry_after = e.response.headers.get('Retry-After')
                    if retry_after:
                        try:
                            delay = int(retry_after)
                        except ValueError:
                            pass
                    print(f"⚠️ 429 during polling (attempt {poll_attempt + 1}/{poll_max_retries}). "
                          f"Retrying in {delay}s...", file=sys.stderr, flush=True)
                    time.sleep(delay)
                    poll_attempt += 1
                else:
                    print(f"❌ 429 polling max retries exceeded for doc handle {document_handle}",
                          file=sys.stderr, flush=True)
                    raise
            else:
                raise

    return data


def append_line_to_file(file_client: ShareFileClient, line: str):
    data = (line + "\n").encode("utf-8")
    with file_write_lock:
        try:
            props  = file_client.get_file_properties()
            offset = props.size
        except Exception:
            file_client.create_file(len(data))
            file_client.upload_file(data)
            return
        file_client.resize_file(offset + len(data))
        file_client.upload_range(data=data, offset=offset, length=len(data))


def delete_file_if_exists(file_client):
    try:
        file_client.delete_file()
        print("🗑️ Existing file deleted")
    except ResourceNotFoundError:
        print("ℹ️ File does not exist, nothing to delete")


class AzureLogHandler(logging.Handler):
    def emit(self, record):
        pass


if __name__ == "__main__":
    main()