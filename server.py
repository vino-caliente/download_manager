from fastapi import FastAPI, HTTPException, Body
from fastapi.staticfiles import StaticFiles
from fastapi.responses import StreamingResponse
from httpx import AsyncClient, HTTPStatusError
import os
import zipfile
import io
import time
import uvicorn
import asyncio
from functools import wraps
from datetime import datetime
from pathlib import Path
from threading import Lock

app = FastAPI(title="File Download & Analytics Service",
            description="""
Service for downloading files from remote API and analyzing digit frequencies.
            
**Features**:
- Download files from remote server with progress tracking
- List downloaded files with pagination
- Calculate digit frequency statistics for selected or all files
- Real-time progress updates via Server-Sent Events (SSE)""")

client = AsyncClient(base_url='http://91.199.149.128:18001', timeout=30.0)

# to create downloaded files folder near script
script_dir = os.path.dirname(__file__)
DOWNLOAD_DIR = os.path.abspath(os.path.join(script_dir, 'downloads'))
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

# at launch need to add all files from dir,
# list will be updated when new files are downloaded
files = []
for file in Path(DOWNLOAD_DIR).iterdir():
    # Convert timestamp to ISO format string
    file_time = datetime.fromtimestamp(file.stat().st_ctime).isoformat()
    files.append((file.name, file_time))
# to avoid simultanious writing and reading
# using threading.Lock because we need to protect shared state
# in both async (download_all_files) and sync (get_file_list, calculate) functions
files_lock = Lock()

# save previously counted files
counted_files = {}

# variables to notify client about downloading process
latest_message = None
notify_condition = asyncio.Condition()

# variables to control process of downloading
download_task = None
is_downloading = False

# server-sent events generator for downloading progress updates
async def event_generator():
    # uses: latest_message, notify_condition - sse progress updates
    global latest_message
    last_send = None
    try:
        while True:
            async with notify_condition:
                await notify_condition.wait_for(lambda: latest_message != last_send)
                last_send = latest_message
            yield f"data: {last_send}\n\n"
    # client disconnected
    except asyncio.CancelledError:
        pass

@app.get('/download_info_stream', tags=["stream"])
def get_event_stream():
    """
    Server-Sent Events (SSE) endpoint for download progress.
        
    Streams real-time progress updates during file download.
    Each event contains a status message.
        
    Example event: `Received 5 file names. Downloaded 3/5`
    """
    return StreamingResponse(event_generator(), media_type='text/event-stream')

def retry_timeout_decorator(func):
    # time between requests
    curr_delay = 1 # second
    last_request = 0

    @wraps(func)
    async def wrapper(*args, **kwargs):
        nonlocal curr_delay, last_request

        MAX_RETRIES = 20
        for i in range(MAX_RETRIES + 1):
            try:
                elapsed =  time.time() - last_request
                if elapsed < curr_delay:
                    await asyncio.sleep(curr_delay - elapsed)

                resp = await func(*args, **kwargs)
                last_request = time.time()

                resp.raise_for_status()
                return resp
            
            except HTTPStatusError as ex:
                if ex.response.status_code == 429:
                    wait_time = int(ex.response.headers.get('Retry-After'))
                    print(f'Rate limit. Waiting {wait_time} seconds')
                    if i == MAX_RETRIES:
                        raise
                    await asyncio.sleep(wait_time)
                    curr_delay *= 2  # if delay is not enough 
                    print(f'Delay between requests increaased. Now {curr_delay}')
                else:
                    raise
        return None
    return wrapper

@retry_timeout_decorator
async def make_request(method, url, **kwargs):
    return await client.request(method, url, **kwargs)

# notify user about changed status of downloading
async def notify_client(message: str):
    # uses: latest_message, notify_condition - send sse updates
    global latest_message
    async with notify_condition:
        latest_message = message
        notify_condition.notify_all()

async def download_all_files():
    # uses: client, DOWNLOAD_DIR, files, files_lock - need for main download logic
    while True:
        # request list of names
        resp_list = await make_request("GET", '/api/files/names')

        names = resp_list.json().get('file_names')
        print(f'\nReceived list of names: {names}')

        l = len(names)
        status = f'Received {l} file names. Downloaded 0/{l}'
        await notify_client(status)

        if l == 0:
            status = f'All files received'
            await notify_client(status)
            break

        # divide list of names into blocks of 3 names
        for i in range(0, l, 3):
            start = i
            end = i + 3 if i+3<=l else l
            block = names[start: end]

            # download files
            payload = {'file_names': block}
            resp_archive = await make_request('POST', '/api/files/download', json=payload)
            archive_data = resp_archive.content
            print(f'Received archive (files {block})')

            try: 
                # extract zip archive and write it
                with io.BytesIO(archive_data) as buf:
                    with zipfile.ZipFile(buf, 'r') as zip:
                        zip.extractall(DOWNLOAD_DIR)

                # mark files as received
                resp_mark = await make_request('POST','/api/files/downloaded', json=payload)
                        
                print(f'Files {block} were unpacked and written to {DOWNLOAD_DIR}')
                # update info about file catalog
                add_time = datetime.now().isoformat()
                with files_lock:
                    for filename in block:
                        files.append((filename, add_time))

                status = f'Received {l} file names. Downloaded {end}/{l}'
                await notify_client(status)

            # extracting error, errors with requests are handled in request decorator
            # if extracting err occurs, file won't be marked as downloaded, so it'll be retried on the next run
            except Exception as ex:
                print(f"Error extracting files {block}: {ex}")
                await notify_client(f"Error extracting files: {ex}")
                continue

@app.post('/download', tags=["download"])
async def start_download():
    """
    Start the file download process.
    
    Initiates background download of all files from remote API.
    Progress can be tracked via /download_info_stream endpoint.
    
    Returns:
    - status: "started" if successful
    
    Errors:
    - 409 Conflict: Download already in progress
    """
    # uses: is_downloading, download_task - start background download task
    global download_task, is_downloading
    
    if is_downloading:
        raise HTTPException(status_code=409, detail="Download in progress")
    
    is_downloading = True
    download_task = asyncio.create_task(download_all_files())
    
    # callback to reset flag
    download_task.add_done_callback(lambda t: set_is_downloading_false())
    
    return {"status": "started"}

def set_is_downloading_false():
    # uses: is_downloading - reset download flag
    global is_downloading
    is_downloading = False

@app.delete('/download', tags=["download"])
async def cancel_download():
    """
    Cancel the ongoing download process.
    
    Stops the background download task if one is running.
    
    Returns:
    - status: "cancelled" if successful
    
    Errors:
    - 404 Not Found: No active download to cancel
    """
    # uses: download_task, is_downloading, notify_client - cancel ongoing download
    global download_task, is_downloading
    
    if not download_task or download_task.done():
        raise HTTPException(status_code=404, detail="No active download")
    
    download_task.cancel()
    is_downloading = False
    await notify_client("Download cancelled")
    
    return {"status": "cancelled"}

@app.get('/file_list', tags=["files"])
def get_file_list(page: int = 1):
    """
    Get paginated list of downloaded files.
    
    Parameters:
    - page: Page number (starts from 1, default: 1)
    
    Returns:
    - files: List of [filename, download_time] tuples
    - total: Total number of files
    - page: Current page number
    - per_page: Number of items per page (10)
    - total_pages: Total number of pages
    """
    # uses: files, files_lock - read file catalog with pagination

    # sort by time
    with files_lock:
        files.sort(key=lambda x: x[1])
        l = len(files)

    N_PAGE_ITEMS = 10
    start = max((page-1) * N_PAGE_ITEMS, 0)
    end = min(start+10, l)
    with files_lock:
        res = files[start: end]

    print(f'Page {page}, items: {res}')
    return {
        "files": res,
        "total": l,
        "page": page,
        "per_page": N_PAGE_ITEMS,
        "total_pages": (l + N_PAGE_ITEMS - 1) // N_PAGE_ITEMS
    }

# count digit frequencies in a file, uses cache
def count(filename: str)->list[int]:
    # uses: counted_files, DOWNLOAD_DIR - count digits with caching
    global counted_files
    file_count = None
    
    # if file was already counted
    if filename in counted_files:
        file_count = counted_files[filename]
    else:
        file_count = [0] * 10
        full_filename = os.path.join(DOWNLOAD_DIR, filename)
    
        with open(full_filename, 'rt') as f:
            content = f.read()
            # believe that file contents only '0' - '9' symbols
            for ch in content:
                file_count[ord(ch) - 48] += 1 # 48 - ord(0)
    
        counted_files[filename] = file_count
    return file_count

@app.post('/calculate', tags=["files"])
def make_calculations(
    file_list: list[str] = Body(...),
    all_files: bool = Body(False)
):
    """
    Calculate digit frequency statistics for files.
    
    Parameters:
    - file_list: List of filenames to analyze (required if all_files=False)
    - all_files: If True, analyze all downloaded files
    
    Returns:
    - For each file: dict with filename as key, digit frequency array as value
    - total: Combined statistics for all analyzed files
    
    Example:
    ```json
    {
        "file1.txt": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "file2.txt": [5, 6, 7, 8, 9, 1, 2, 3, 4, 0],
        "total": [6, 8, 10, 12, 14, 7, 9, 11, 13, 10]
    }
    """
    # uses: files, files_lock, counted_files, DOWNLOAD_DIR - calculate statistics
    res = {}
    full_count = [0] * 10

    if all_files:
        with files_lock:
            file_list = [f[0] for f in files]

    for filename in file_list:
        file_count = count(filename)
        
        for i in range(10):
            full_count[i] += file_count[i]
        
        res[filename] = file_count
    res['total'] = full_count
    print(f"Counted: {res}")
    return res

@app.on_event("shutdown")
async def shutdown_event():
    # uses: client, download_task - clean up resources on shutdown
    await client.aclose()
    if download_task and not download_task.done():
        download_task.cancel()

app.mount('/static', StaticFiles(directory='static'), name='static')
app.mount('/', StaticFiles(directory='static', html=True), name='static')

if __name__ == "__main__":
    uvicorn.run('server:app', host="127.0.0.1", port=8000)