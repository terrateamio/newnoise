import asyncio
import os

import aiohttp
from tqdm.asyncio import tqdm

CHUNK_SIZE = 1024  # 1KB chunks
TIMEOUT_SECONDS = 300  # seconds for timeout
TIMEOUT = aiohttp.ClientTimeout(total=TIMEOUT_SECONDS)
MAX_CONCURRENT = 16  # max concurrent downloads
FILE_PROGRESS_THRESHOLD = 100 * 1024 * 1024  # 100 MB in bytes


async def fetch_file(session, url, dst_file, semaphore, pbar=None):
    """
    Downloads a single file from a URL to a specified destination path.

    This coroutine:
    - Uses a semaphore to limit the number of concurrent downloads.
    - Sends a HEAD request to the URL to pre-check resource.
    - Downloads the file in chunks and writes it to disk.
    - Prints a success message upon completion or raises an exception on failure.
    - Updates tqdm progress bar on completion.

    Parameters:
    - session (aiohttp.ClientSession): The session used for HTTP requests.
    - url (str): The full URL of the file to download.
    - dst_file (str): The full path where the file should be saved.
    - semaphore (asyncio.Semaphore): Semaphore used to control concurrency.
    - pbar: Optional tqdm progress bar for tracking overall download progress.
    """
    async with semaphore:
        async with session.head(url) as response:
            total_size = int(response.headers.get('content-length', 0))
            
            async with session.get(url) as response:
                if response.status == 200:
                    # Create nested progress bar for files larger than threshold
                    desc = os.path.basename(dst_file)
                    file_progress = tqdm(
                        total=total_size,
                        unit='iB',
                        unit_scale=True,
                        unit_divisor=1024,
                        leave=False,
                        desc=desc
                    ) if total_size > FILE_PROGRESS_THRESHOLD else None
                    
                    # Download in chunks
                    with open(dst_file, "wb") as f:
                        downloaded = 0
                        async for chunk in response.content.iter_chunked(CHUNK_SIZE):
                            f.write(chunk)
                            downloaded += len(chunk)
                            if file_progress:
                                file_progress.update(len(chunk))
                    
                    if file_progress:
                        file_progress.close()
                    if pbar:
                        pbar.update(1)
                else:
                    raise Exception(
                        f"Failed to download {url}. Status code: {response.status}"
                    )


async def fetch_filepairs(filepairs, max_concurrent=MAX_CONCURRENT, show_progress=False):
    """
    Downloads multiple files concurrently with a concurrency limit.

    This coroutine:
    - Accepts a list of (URL, destination path) pairs.
    - Ensures the directory structure for each destination file exists.
    - Constructs the full URL using an environment-specific API prefix.
    - Uses a semaphore to limit the number of concurrent downloads.
    - Optionally displays tqdm progress bar for tracking overall download progress.

    Parameters:
    - filepairs (List[Tuple[str, str]]): List of (relative URL, local path) pairs to download.
    - max_concurrent (int): Maximum number of concurrent downloads (default is MAX_CONCURRENT).
    - show_progress (bool): Whether to display tqdm progress bar (default is False).
    """
    semaphore = asyncio.Semaphore(max_concurrent)
    async with aiohttp.ClientSession(timeout=TIMEOUT) as session:
        # Convert generator to list to get length for progress bar
        filepairs = list(filepairs)
        pbar = tqdm(total=len(filepairs), unit="file") if show_progress else None
        try:
            tasks = []
            for url, dst_path in filepairs:
                # prepare service specific directories
                dst_parents = os.path.dirname(dst_path)
                if dst_parents:
                    os.makedirs(dst_parents, exist_ok=True)

                # coroutine for each URL
                tasks.append(fetch_file(session, url, dst_path, semaphore, pbar))

            # make fetch happen
            await asyncio.gather(*tasks)
        finally:
            if pbar:
                pbar.close()