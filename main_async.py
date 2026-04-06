import os
import sys
import io
import json
import time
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

from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock, Semaphore

# below for telemetry = MS support
from azure.monitor.opentelemetry import configure_azure_monitor
from opentelemetry import trace
from fastapi import FastAPI

from azure.identity import DefaultAzureCredential


### !!! for local use
#from dotenv import find_dotenv, load_dotenv

# Your internal modules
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


# Thread-safe file writing lock
file_write_lock = Lock()

# Thread-safe endpoint rotation lock
endpoint_lock = Lock()

# Rate limiting semaphore (allows N concurrent API calls)
# This will be initialized in main() based on MAX_WORKERS


class EndpointRotator:
    """Thread-safe round-robin endpoint selector."""

    def __init__(self, endpoints: list[str]):
        if not endpoints:
            raise ValueError("At least one Azure AI endpoint must be provided.")
        self._cycle = cycle(endpoints)
        self._lock = Lock()
        self.endpoints = endpoints
        print(f"✅ EndpointRotator initialized with {len(endpoints)} endpoint(s):")
        for ep in endpoints:
            print(f"   • {ep}")

    def next(self) -> str:
        with self._lock:
            return next(self._cycle)


def parse_endpoints(raw: str) -> list[str]:
    """Parse a comma-separated list of endpoint URLs, stripping whitespace."""
    return [ep.strip().rstrip("/") + "/" for ep in raw.split(",") if ep.strip()]


def main():

    # opentelemetry changes
    configure_azure_monitor()

    logger = logging.getLogger(__name__)
    logger.addHandler(AzureLogHandler())
    logger.setLevel(logging.INFO)

    logger.info(" ✅ Container App started")

    try:
        # suppress https insecure warnings for onbase
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        
        # ---- env vars ----
        max_records         = int(os.getenv("MAX_RECORDS", "0"))  # 0 = no limit
        max_workers         = int(os.getenv("MAX_WORKERS", "15"))  # default 15 threads
        poll_max_retries    = int(os.getenv("POLL_MAX_RETRIES", "3"))  # default 3 times
        rate_limit_delay    = float(os.getenv("RATE_LIMIT_DELAY", "0.1"))  # delay between API calls in seconds

        storage_account     = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
        storage_key         = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
        file_share_name     = os.getenv("AZURE_FILE_SHARE_NAME")
        base_dir            = os.getenv("AZURE_FILE_BASE_DIR", "dochandles")
        extract_yyyy        = os.getenv("EXTRACT_YYYY")
        extract_mm          = os.getenv("EXTRACT_MM")

        # cosmos db account 
        COSMOS_ENDPOINT      = os.getenv("COSMOS_ENDPOINT")
        COSMOS_KEY           = os.getenv("COSMOS_KEY")
        COSMOS_DB            = os.getenv("COSMOS_DB")

        # Azure file name - for writing CU extract as JSON 
        cu_json_file_share_name = os.getenv("AZURE_CU_JSON_FILE_SHARE_NAME")
        output_dir              = os.getenv("AZURE_CU_JSON_OUTPUT_DIR", "output")

        onbase_api_host     = os.getenv("ONBASE_API_HOST", "api.saif.com")  # e.g. "api.saif.com" or "apitest.saif.com"

        logging.basicConfig(level=logging.WARNING)

        # ---- Multi-endpoint support ----
        # AZURE_AI_ENDPOINTS: comma-separated list, e.g.:
        #   "https://endpoint1.azure.com/,https://endpoint2.azure.com/"
        # Falls back to AZURE_AI_ENDPOINT (single) for backwards compatibility.
        raw_endpoints = os.getenv("AZURE_AI_ENDPOINTS") or os.getenv("AZURE_AI_ENDPOINT", "")
        if not raw_endpoints:
            raise ValueError("Must set AZURE_AI_ENDPOINTS (or AZURE_AI_ENDPOINT) environment variable.")

        endpoint_list = parse_endpoints(raw_endpoints)
        endpoint_rotator = EndpointRotator(endpoint_list)

        API_VERSION               = "2025-11-01"
        analyzer_id               = os.getenv("AZURE_AI_ANALYZER_ID")
   
        print(f'!!! Parameters: YYYY={extract_yyyy}, MM={extract_mm}, max_records={max_records}, max_workers={max_workers}')
        print(f'!!! Rate limit delay: {rate_limit_delay}s between API calls')
        print(f'!!! Endpoints ({len(endpoint_list)}): {endpoint_list}')
        print(f'!!! API_VERSION: {API_VERSION} ')
        print(f'!!! ANALYZER_ID: {analyzer_id} ')

        print(f'!!! ONBASE_API_HOST: {onbase_api_host}')   # ← add this line

        extract_yyyy_mm = f"{int(extract_yyyy):04d}-{int(extract_mm):02d}"
        file_name = f"dochandles_{extract_yyyy_mm}.csv"  

        # Managed identity change
        credential = DefaultAzureCredential()
        token = credential.get_token("https://ai.azure.com/.default")

        print(f'!!! Managed Identity token acquired.')

        # ---- connect to Azure File Share ----
        service_client = ShareServiceClient(
            account_url=f"https://{storage_account}.file.core.windows.net",
            credential=storage_key
        )
        print('!!! Storage acct init complete')
        
        share_client = service_client.get_share_client(file_share_name)
        print('!!! Storage acct got share name complete')
        
        base_dir_client = share_client.get_directory_client(base_dir)
        print('!!! base_dir_client complete')
        
        # prepare to read azure file share
        file_client = base_dir_client.get_file_client(file_name)
        print(f"✅ filename {file_name}")

        ####### prepare file share for json dump
        cu_json_share_client = service_client.get_share_client(cu_json_file_share_name)
        base_dir_client = cu_json_share_client.get_directory_client(output_dir)

        # prepare for cosmos bulk load
        output_file_name = f"cosmos_extract_{extract_yyyy_mm}.jsonl"
        output_file_client = base_dir_client.get_file_client(output_file_name)

        delete_file_if_exists(output_file_client)

        ####### end of file share json dump
        
        df = read_dochandles_to_df(file_client)
        print(df.head())

        # Limit records if specified
        if max_records > 0:
            df = df.head(max_records)
            print(f"Limited to {max_records} records")

        total_records = len(df)
        print(f"\n🚀 Starting multithreaded processing with {max_workers} workers for {total_records} records\n")

        # Rate limiter to prevent overwhelming the APIs
        rate_limiter = Semaphore(max_workers)
        
        # Process records in parallel
        processed_count = 0
        error_count = 0
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all tasks — each thread picks its own endpoint via the rotator
            future_to_row = {
                executor.submit(
                    process_single_document,
                    row,
                    endpoint_rotator,       # <-- rotator instead of single endpoint
                    API_VERSION,
                    analyzer_id,
                    output_file_client,
                    rate_limiter,
                    rate_limit_delay,
                    poll_max_retries,
                    token,
                    onbase_api_host     
                ): (idx, row) 
                for idx, row in df.iterrows()
            }
            
            # Process completed tasks with progress bar
            with tqdm(total=total_records, desc="Processing documents") as pbar:
                for future in as_completed(future_to_row):
                    idx, row = future_to_row[future]
                    try:
                        result = future.result()
                        if result['success']:
                            processed_count += 1
                        else:
                            error_count += 1
                            print(f"⚠️ Document {result['document_handle']} failed: {result['error']}")
                    except Exception as exc:
                        error_count += 1
                        print(f"❌ Row {idx} generated exception: {exc}")
                    
                    pbar.update(1)
                    
                    # Progress logging every 100 records
                    if (processed_count + error_count) % 100 == 0:
                        print(f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] "
                              f"Processed: {processed_count}, Errors: {error_count}")

        print(f"\n✅ Multithreaded processing complete!")
        print(f"   Total: {total_records} | Success: {processed_count} | Errors: {error_count}\n")

        # Download entire file from azure file share and upload to cosmos DB
        print(f"About to initiate ShareFileClient for Cosmos upload")

        file_client = ShareFileClient(
            account_url=f"https://{storage_account}.file.core.windows.net",
            share_name=cu_json_file_share_name,
            file_path=f"{output_dir}/{output_file_name}",
            credential=storage_key 
        )

        # Download file content
        print(f"Downloading {output_file_name} from Azure File Share...")
        download_stream = file_client.download_file()
        file_content = download_stream.readall().decode('utf-8')

        # --- CONNECT TO COSMOS DB ---
        COSMOS_CONTAINER = 'container_input'
        
        client = CosmosClient(COSMOS_ENDPOINT, COSMOS_KEY)
        database = client.get_database_client(COSMOS_DB)
        container = database.get_container_client(COSMOS_CONTAINER)

        # --- BULK INSERT DOCUMENTS ---
        print("Preparing documents for Cosmos DB...")

        documents = []
        for line in file_content.strip().splitlines():
            if line:
                doc = json.loads(line)
                documents.append(doc)

        print(f"Loaded {len(documents)} documents from file. Starting bulk insert...")

        # Use threading for Cosmos DB inserts as well
        cosmos_workers = min(10, max_workers)  # Limit Cosmos workers to avoid throttling
        cosmos_errors = 0
        
        with ThreadPoolExecutor(max_workers=cosmos_workers) as executor:
            futures = [executor.submit(upsert_document, container, doc) for doc in documents]
            
            with tqdm(total=len(documents), desc="Uploading to Cosmos") as pbar:
                for future in as_completed(futures):
                    try:
                        future.result()
                    except Exception as e:
                        cosmos_errors += 1
                    pbar.update(1)

        print(f"Bulk load complete ✅ (Errors: {cosmos_errors})")

    except Exception as e:
        print(f"❌ Fatal error in main: {e}", file=sys.stderr)
        traceback.print_exc()


def process_single_document(row, endpoint_rotator: EndpointRotator,
                             API_VERSION, analyzer_id,
                             output_file_client, rate_limiter,
                             rate_limit_delay, poll_max_retries, token,
                             onbase_api_host: str = "api.saif.com"
                             ):
    """
    Process a single document row. This function is called by each thread.
    Each call picks the next available endpoint via round-robin rotation.
    Returns a dict with success status and error info if applicable.
    """
    document_handle = int(row['dochandle'])
    claim_number = int(row['claimnumber'])
    
    result = {
        'success': False,
        'document_handle': document_handle,
        'claim_number': claim_number,
        'error': None
    }
    
    try:
        # Pick endpoint for this document (round-robin)
        azure_ai_endpoint = endpoint_rotator.next()

        # Rate limiting - wait for permission to call API
        with rate_limiter:
            # Optional: add small delay between API calls
            if rate_limit_delay > 0:
                time.sleep(rate_limit_delay)
            
            # ---- Fetch file from OnBase ----
            file_bytes = fetch_api(document_handle,onbase_api_host)
            
        # Analyze with Azure AI (outside rate limiter to allow other threads to fetch)
        analyze_status = ''
        print(f"➡️ analyze binary {document_handle} via {azure_ai_endpoint}", flush=True)
        analysis_result = analyze_binary_bytes(
            azure_ai_endpoint,
            API_VERSION,
            analyzer_id,
            file_bytes,
            analyze_status,
            document_handle,
            poll_max_retries,
            token
        )
        print(f"⬅️ analyze binary finished POST {document_handle}", flush=True)

        # Build unique Cosmos ID
        cosmos_id = f"{claim_number}_{document_handle}"

        # Extract fields
        fields_extracted = {
            "id": cosmos_id,
            "analysis_result_id": analysis_result.get("id"),
            "analyzer_id":analyzer_id,
            "document_handle": document_handle,
            "claim_number": claim_number,
            "status": analysis_result.get("status"),
            "update_ts": datetime.now(timezone.utc).isoformat(timespec='seconds'),
            "fields": (
                analysis_result
                .get("result", {})
                .get("contents", [{}])[0]
                .get("fields", {})
            )
        }

        json_line = json.dumps(fields_extracted, ensure_ascii=False)
        
        # Thread-safe file write
        append_line_to_file(output_file_client, json_line)
        
        result['success'] = True
        
    except Exception as e:
        result['error'] = str(e)
        print(f"⚠️ Error processing document_handle {document_handle}: {e}", file=sys.stderr)
    
    return result


def upsert_document(container, doc):
    """Helper function to upsert a single document to Cosmos DB"""
    try:
        container.upsert_item(doc)
    except exceptions.CosmosHttpResponseError as e:
        print(f"Error inserting document {doc.get('id')}: {e}")
        raise


def read_dochandles_to_df(file_client):
    # ---- download file ----
    download_stream = file_client.download_file()
    csv_bytes = download_stream.readall()

    print(f"✅ file download successful!")

    # ---- load into pandas ----
    df = pd.read_csv(io.BytesIO(csv_bytes))

    print(f"✅ Loaded {len(df)} records from Azure Files")
    return df


def fetch_api(document_handle, onbase_api_host: str = "api.saif.com"):

    doc_url = f"https://{onbase_api_host}/ImagingAPI/v1/images/getbydocumenthandle/{document_handle}/download/"

    headers = {
        "Accept": "application/json"
    }
    
    response = requests.get(doc_url, verify=False, headers=headers)
    response.raise_for_status()
    
    data = response.json()
    fileext = data["Extension"].lower()
    base64_pdf = data["File"]
    file_bytes = base64.b64decode(base64_pdf)

    return file_bytes


def get_content_type(filext: str) -> str:
    """
    Returns the correct Content-Type for Azure Content Understanding
    based on file extension.
    """
    if not filext:
        raise ValueError("filext is required")

    filext = filext.lower().lstrip(".")

    if filext in ("tif", "tiff"):
        return "image/tiff"
    elif filext == "pdf":
        return "application/pdf"
    else:
        raise ValueError(f"Unsupported file extension: {filext}")


def analyze_binary_bytes(AZURE_AI_ENDPOINT, API_VERSION, analyzer_id,
                         file_bytes: bytes, analyze_status,
                         document_handle, poll_max_retries, token):
    """
    Analyze binary bytes using Azure AI Content Understanding.
    Includes retry logic with exponential backoff for 429 errors.
    Uses the endpoint passed in (one of many from the rotator).
    """
    
    content_type = "application/pdf"
    url = f"{AZURE_AI_ENDPOINT}contentunderstanding/analyzers/{analyzer_id}:analyzeBinary"
    params = {"api-version": API_VERSION, "_overload": "analyzeBinary"}

    headers = {
        "Authorization": f"Bearer {token.token}",
        "Content-Type": "application/json"
    }

    # Retry logic for initial POST request
    max_retries = 5
    base_delay = 1  # seconds
    
    for attempt in range(max_retries):
        try:
            resp = requests.post(url, params=params, headers=headers, data=file_bytes)
            resp.raise_for_status()
            break  # Success, exit retry loop
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                if attempt < max_retries - 1:
                    # Exponential backoff: 2, 4, 8, 16, 32 seconds
                    delay = base_delay * (2 ** attempt)
                    # Check for Retry-After header from the API
                    retry_after = e.response.headers.get('Retry-After')
                    if retry_after:
                        try:
                            delay = int(retry_after)
                        except ValueError:
                            pass
                    print(f"⚠️ 429 Too Many Requests on {AZURE_AI_ENDPOINT} (attempt {attempt + 1}/{max_retries}). "
                          f"Retrying in {delay}s...", file=sys.stderr, flush=True)
                    time.sleep(delay)
                else:
                    print(f"❌ 429 Too Many Requests - Max retries exceeded on {AZURE_AI_ENDPOINT}", file=sys.stderr, flush=True)
                    raise
            else:
                raise  # Re-raise non-429 errors

    op_loc = resp.headers.get("Operation-Location")
    if not op_loc:
        raise RuntimeError("Missing Operation-Location header in response")
    
    # Wait for 6 secs before polling for response = this will prevent the 429 on polling hopefully 
    delay = 6
    time.sleep(delay)

    # Retry logic for polling; poll_max_retries is passed as param
    poll_attempt = 0
    
    while True:
        try:
            poll = requests.get(op_loc, headers=headers)
            poll.raise_for_status()
            poll_attempt = 0  # Reset on success
            
            data = poll.json()
            analyze_status = data.get("status")
            
            if analyze_status in ("Succeeded", "Failed", "Cancelled"):
                break
            time.sleep(0.5)  # Poll every 0.5 seconds
            
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                if poll_attempt < poll_max_retries:
                    delay = 2 * (2 ** poll_attempt)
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
                    print(f"❌ 429 during polling - Max retries exceeded for doc handle {document_handle}", file=sys.stderr, flush=True)
                    raise
            else:
                raise

    return data


def append_line_to_file(file_client: ShareServiceClient, line: str):
    """Thread-safe file append operation"""
    data = (line + "\n").encode("utf-8")

    # Use lock to ensure thread-safe file operations
    with file_write_lock:
        try:
            props = file_client.get_file_properties()
            offset = props.size
        except Exception:
            # File does not exist yet
            file_client.create_file(len(data))
            file_client.upload_file(data)
            return

        file_client.resize_file(offset + len(data))
        file_client.upload_range(
            data=data,
            offset=offset,
            length=len(data)
        )


def delete_file_if_exists(file_client):
    try:
        file_client.delete_file()
        print("🗑️ Existing file deleted")
    except ResourceNotFoundError:
        print("ℹ️ File does not exist, nothing to delete")


# Placeholder for AzureLogHandler - replace with your actual implementation
class AzureLogHandler(logging.Handler):
    def emit(self, record):
        pass


#################### main ###########################

if __name__ == "__main__":
    main()