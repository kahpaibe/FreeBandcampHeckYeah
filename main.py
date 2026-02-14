import asyncio
import aiohttp
import aiofiles
import json
import logging
import random
import time as _time
from pathlib import Path
from typing import Optional
from urllib.parse import urljoin

from aiohttp import ClientResponse
from bs4 import BeautifulSoup
from functools import partial

from kahscrape.kahscrape import KahRatelimitedFetcher, get_domain

# ==================================================================
#  General setup
# ==================================================================

PATH_CURRENT = Path(__file__).parent
PATH_OUTPUT = PATH_CURRENT / "output"
PATH_LOG = PATH_OUTPUT / "logger.log"

PATH_LOG.parent.mkdir(parents=True, exist_ok=True)
LOGGER = logging.getLogger("main_logger")
LOGGER.setLevel(logging.DEBUG)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
# File handler
file_handler = logging.FileHandler(PATH_LOG)
file_handler.setLevel(logging.DEBUG)
file_handler.setFormatter(formatter)
LOGGER.addHandler(file_handler)
# Console handler
console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
console_handler.setFormatter(formatter)
LOGGER.addHandler(console_handler)

# ==================================================================
#  Utilities
# ==================================================================

async def get_fetcher() -> KahRatelimitedFetcher:
    session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10.0))
    return KahRatelimitedFetcher(session=session, logger=LOGGER, cc_min_wait_time=0.25)

# ==================================================================
#  Pipelines
# ==================================================================

async def onerr(
        fetcher: KahRatelimitedFetcher, 
        url: str, e: Exception, 
        resp: ClientResponse | None = None, 
        data: bytes | None = None
    ):
    LOGGER.warning(f"Error occurred while fetching {url}:\n\t{e=}")
    return


# Collected results: list of (release_url, format_name, size_bytes, cdn_url, local_path)
RESULTS: list[tuple[str, str, int, str | None, str | None]] = []
def size_to_bytes(size_str: str) -> Optional[int]:
    size_str = size_str.strip().upper()
    size: Optional[float] = None
    if size_str.endswith("KB"):
        size = float(size_str[:-2].strip())*1024
    elif size_str.endswith("MB"):
        size = float(size_str[:-2].strip())*1024**2
    elif size_str.endswith("GB"):
        size = float(size_str[:-2].strip())*1024**3
    elif size_str.endswith("TB"):
        size = float(size_str[:-2].strip())*1024**4
    elif size_str.endswith("B"):
        size = float(size_str[:-1].strip())
    else:
        return None
    return int(size) if size else None

# determine file extension from response headers, URL, content or hints
def detect_extension(resp: ClientResponse | None, data: bytes | None, url: str | None, format_hint: Optional[str] = None) -> str:
    # 1) Content-Disposition filename
    try:
        if resp is not None:
            cd = resp.headers.get("Content-Disposition")
            if cd:
                # naive parse for filename="..." or filename=...
                if "filename*=" in cd:
                    # filename*=UTF-8''name.ext
                    try:
                        part = cd.split("filename*=", 1)[1]
                        filename = part.split("'" )[-1].split(";")[0].strip().strip('"')
                        ext = Path(filename).suffix
                        if ext:
                            return ext
                    except Exception:
                        pass
                if "filename=" in cd:
                    try:
                        part = cd.split("filename=", 1)[1]
                        filename = part.split(";")[0].strip().strip('"')
                        ext = Path(filename).suffix
                        if ext:
                            return ext
                    except Exception:
                        pass
    except Exception:
        pass

    # 2) URL path
    try:
        if url:
            from urllib.parse import urlparse
            p = Path(urlparse(url).path)
            if p.suffix:
                return p.suffix
    except Exception:
        pass

    # 3) Content-Type header
    try:
        if resp is not None:
            ctype = (resp.headers.get("Content-Type") or "").split(";")[0].lower()
            mime_map = {
                "audio/flac": ".flac",
                "audio/x-flac": ".flac",
                "audio/mpeg": ".mp3",
                "audio/mp3": ".mp3",
                "audio/x-wav": ".wav",
                "audio/wav": ".wav",
                "audio/vnd.wave": ".wav",
                "audio/aiff": ".aiff",
                "audio/x-aiff": ".aiff",
                "audio/ogg": ".ogg",
                "application/ogg": ".ogg",
                "application/zip": ".zip",
                "application/x-zip-compressed": ".zip",
                "application/x-7z-compressed": ".7z",
                "application/x-rar-compressed": ".rar",
            }
            if ctype in mime_map:
                return mime_map[ctype]
    except Exception:
        pass

    # 4) Magic bytes (inspect up to first 512 bytes)
    try:
        if data:
            prefix = data[:512]
            if prefix.startswith(b"PK\x03\x04") or prefix.startswith(b"PK\x05\x06") or prefix.startswith(b"PK\x07\x08"):
                return ".zip"
            if prefix.startswith(b"fLaC"):
                return ".flac"
            if prefix.startswith(b"OggS"):
                return ".ogg"
            if prefix.startswith(b"RIFF") and prefix[8:12] == b"WAVE":
                return ".wav"
            if prefix.startswith(b"FORM") and prefix[8:12] == b"AIFF":
                return ".aiff"
            if prefix.startswith(b"ID3") or (len(prefix) >= 2 and prefix[0] == 0xFF and (prefix[1] & 0xE0) == 0xE0):
                return ".mp3"
            if prefix.startswith(b"7z\xBC\xAF\'\x1C"):
                return ".7z"
            if prefix.startswith(b"Rar!\x1A\x07\x00") or prefix.startswith(b"Rar!\x1A\x07\x01\x00"):
                return ".rar"
    except Exception:
        pass

    # 5) format hint (from Bandcamp metadata)
    try:
        if format_hint:
            fh = format_hint.lower()
            if "flac" in fh:
                return ".flac"
            if "mp3" in fh:
                return ".mp3"
            if "wav" in fh:
                return ".wav"
            if "aiff" in fh or "aif" in fh:
                return ".aiff"
            if "ogg" in fh:
                return ".ogg"
            if "zip" in fh:
                return ".zip"
    except Exception:
        pass

    return ".bin"


def sanitize_filename(name: str) -> str:
    """Decode and replace unsafe filename characters.

    - decodes percent-encoding, normalizes unicode, replaces illegal chars with '_',
      collapses whitespace, trims length, avoids Windows reserved names.
    """
    import re
    import unicodedata
    from urllib.parse import unquote

    if not name:
        return "file"
    # decode percent-encoding
    try:
        name = unquote(name)
    except Exception:
        pass
    # normalize and trim
    name = unicodedata.normalize("NFKC", name).strip()
    # replace characters illegal in filenames
    name = re.sub(r'[<>:\"/\\|?*\x00-\x1f]+', '_', name)
    # collapse whitespace and replace with underscore
    name = re.sub(r'\s+', '_', name)
    # collapse repeated underscores
    name = re.sub(r'__+', '_', name)
    # remove trailing dots/spaces
    name = name.rstrip('. ')
    # limit length
    if len(name) > 200:
        name = name[:200]
    # avoid Windows reserved names
    if re.match(r'^(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$', name, re.IGNORECASE):
        name = '_' + name
    if not name:
        return 'file'
    return name


def extract_filename_from_resp_or_url(resp: ClientResponse | None, url: str | None) -> str | None:
    """Try to obtain an original filename from Content-Disposition or URL path."""
    try:
        if resp is not None:
            cd = resp.headers.get("Content-Disposition")
            if cd:
                # filename*=UTF-8''name.ext or filename="name.ext"
                try:
                    if "filename*=" in cd:
                        part = cd.split("filename*=", 1)[1]
                        filename = part.split("'" )[-1].split(";")[0].strip().strip('"')
                        try:
                            from urllib.parse import unquote
                            filename = unquote(filename)
                        except Exception:
                            pass
                        return Path(filename).name
                    if "filename=" in cd:
                        part = cd.split("filename=", 1)[1]
                        filename = part.split(";")[0].strip().strip('"')
                        try:
                            from urllib.parse import unquote
                            filename = unquote(filename)
                        except Exception:
                            pass
                        return Path(filename).name
                except Exception:
                    pass
    except Exception:
        pass

    # fallback to last component of URL path
    try:
        if url:
            from urllib.parse import urlparse, unquote
            p = Path(unquote(urlparse(url).path))
            if p.name:
                return p.name
    except Exception:
        pass

    return None


def ensure_unique_path(p: Path) -> Path:
    """If `p` exists, return a non-colliding path with numeric suffix."""
    if not p.exists():
        return p
    base = p.stem
    suf = p.suffix
    parent = p.parent
    for i in range(1, 1000):
        cand = parent / f"{base}-{i}{suf}"
        if not cand.exists():
            return cand
    return p


async def download_to_path(session: aiohttp.ClientSession, url: str, dest: Path, format_hint: Optional[str] = None, timeout: float | None = 300.0) -> Path | None:
    """Stream `url` into `dest`, auto-detect extension, return final Path or None.

    - `timeout` is a per-request total timeout in seconds (defaults to 300s).
    """
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/117.0.0.0 Safari/537.36"}
    temp = None
    try:
        req_timeout = aiohttp.ClientTimeout(total=timeout) if timeout is not None else None
        async with session.get(url, headers=headers, timeout=req_timeout) as resp:
            if resp.status != 200:
                LOGGER.warning(f"Download failed {url} status={resp.status}")
                return None

            # stream to a temp file while capturing the first chunk for sniffing
            dest_parent = dest.parent
            dest_parent.mkdir(parents=True, exist_ok=True)
            temp = dest_parent / (dest.name + ".part")

            first_chunk = None
            written = 0
            final = dest
            async with aiofiles.open(temp, "wb") as f:
                i = 0
                async for chunk in resp.content.iter_chunked(64 * 1024):
                    if i == 0:
                        first_chunk = chunk
                        guessed_ext = detect_extension(resp, first_chunk, url, format_hint)

                        # try to preserve original filename when available (Content-Disposition or URL)
                        orig_name = extract_filename_from_resp_or_url(resp, url)
                        if orig_name:
                            base = sanitize_filename(Path(orig_name).stem)
                            # prefix with the item-id directory name (dest.parent.name) to avoid collisions
                            pref = dest.parent.name or "item"
                            final = dest.parent / f"{pref}_{base}{guessed_ext}"
                        else:
                            final = dest.with_suffix(guessed_ext)

                        final = ensure_unique_path(final)
                    await f.write(chunk)
                    written += len(chunk)
                    i += 1

            if first_chunk is None:
                # no data
                try:
                    if temp.exists():
                        temp.unlink()
                except Exception:
                    pass
                return None

            # move temp -> final (overwrite if needed)
            try:
                final.replace(temp)
            except Exception:
                # fallback to rename
                temp.rename(final)
            return final
    except Exception as e:
        LOGGER.debug(f"Download error for {url}: {e}")
        try:
            if temp and temp.exists():
                temp.unlink()
        except Exception:
            pass
        return None

# //////////////////////////////////////////////////////////////
#  Bandcamp release page
# //////////////////////////////////////////////////////////////
async def onreq_release_page(fetcher: KahRatelimitedFetcher, resp: ClientResponse, data: bytes):    
    LOGGER.info(f"Successfully fetched {resp.url} ({len(data)} bytes). Processing...")
    content = BeautifulSoup(data, "lxml")

    # === Processing ===

    # Get <h4 class="ft compound-button main-button">
    download_section = content.select_one("h4.ft.compound-button.main-button")
    if download_section is None:
        LOGGER.warning(f"Could not find download section for {resp.url}. Skipping...")
        return
    # Get <button class="download-link buy-link" type="button">
    download_button = download_section.select_one("button.download-link.buy-link")
    if download_button is None:
        LOGGER.warning(f"Could not find download button for {resp.url}. Skipping...")
        return

    # Case 1: "Free Download" button
    if "free" in download_button.get_text(strip=True).lower():
        
        # try to parse embedded tralbum JSON (contains trackinfo/file urls and freeDownloadPage)
        tralbum_tag = content.select_one("[data-tralbum]")
        tralbum = None
        if tralbum_tag and tralbum_tag.has_attr("data-tralbum"):
            try:
                tralbum = json.loads(str(tralbum_tag["data-tralbum"]))
            except Exception as e:
                LOGGER.debug(f"failed parsing data-tralbum JSON: {e}")

        # prefer explicit free download page if present in the JSON
        free_page = None
        if tralbum:
            free_page = tralbum.get("freeDownloadPage") or (tralbum.get("current") or {}).get("freeDownloadPage")

        if free_page:
            free_page_url = urljoin(str(resp.url), free_page)
            LOGGER.info(f"Found free download page: {free_page_url}")

            # Fetch free download
            await fetcher.fetch(
                free_page_url,
                onreq_free_download_page,
                onerr
            )
    # Case 2: not explicitly free
    else:
        if "name your price" in download_section.get_text().lower():
            # name your price button

            # parse data-tralbum if present (pricing fields often live there)
            tralbum_tag = content.select_one("[data-tralbum]")
            tralbum = None
            if tralbum_tag and tralbum_tag.has_attr("data-tralbum"):
                try:
                    tralbum = json.loads(str(tralbum_tag["data-tralbum"]))
                except Exception as e:
                    LOGGER.debug(f"failed parsing data-tralbum JSON for NYP: {e}")

            # prefer a single, explicit action URL (match the page's tralbum JSON when available)
            free_page = tralbum.get("freeDownloadPage") if tralbum else None

            if free_page:
                free_page_url = urljoin(str(resp.url), free_page)
                
                # Fetch free download
                await fetcher.fetch(
                    free_page_url,
                    onreq_free_download_page,
                    onerr
                )
        else:
            # Other, do nothing
            return

# //////////////////////////////////////////////////////////////
#  Bandcamp free download page
# //////////////////////////////////////////////////////////////
async def onreq_free_download_page(fetcher: KahRatelimitedFetcher, resp: ClientResponse, data: bytes):    
    LOGGER.info(f"Successfully fetched {resp.url} ({len(data)} bytes). Processing...")
    content = BeautifulSoup(data, "lxml")

    # === Processing ===

    # Get data-blob of <div id="pagedata" data-blob="...">
    pagedata_div = content.select_one("div#pagedata")
    if not pagedata_div or not pagedata_div.has_attr("data-blob"):
        LOGGER.warning(f"Could not find pagedata div with data-blob for {resp.url}")
        return
    
    pagedata_blob = pagedata_div["data-blob"]
    json_blob = json.loads(str(pagedata_blob))

    # Get list of downloads
    digital_items = json_blob.get("digital_items", [])
    if not digital_items:
        LOGGER.warning(f"Could not find digital_items in pagedata blob for {resp.url}")
        return

    for digital_item in digital_items:
        # Collect sizes/URLs for all downloads but DO NOT probe redirects for each one.
        # We'll only resolve the final CDN URL for the chosen "best" format below.
        raw_formats: list[tuple[str, int, str | None]] = []  # (format, size, raw_url)
        downloads = digital_item.get("downloads", {})
        for item_name, item in downloads.items():
            # LOGGER.debug(f"Processing download item: {item}")
            size = size_to_bytes(item.get("size_mb", "0MB"))
            if not size:
                continue
            raw_url = item.get("url")
            raw_formats.append((item_name, size, raw_url))

        if not raw_formats:
            LOGGER.warning(f"No download entries with sizes for {resp.url}")
            continue

        # choose the best format index (prefer FLAC, otherwise largest size)
        flac_idxs = [i for i, f in enumerate(raw_formats) if "flac" in f[0].lower()]
        if flac_idxs:
            flac_idxs.sort(key=lambda i: raw_formats[i][1], reverse=True)
            best_idx = flac_idxs[0]
        else:
            best_idx = max(range(len(raw_formats)), key=lambda i: raw_formats[i][1])

        # resolve template URL → real CDN URL via the statdownload API
        # Bandcamp's JS replaces /download/ with /statdownload/ and adds .rand & .vrs params.
        # The JSON response contains { result: "ok", download_url: "https://p4.bcbits.com/..." }
        # If a retry_url is returned, we must loop: replace /download/ → /statdownload/ again
        # and re-request until we get a final download_url.
        best_name, best_size, best_raw_url = raw_formats[best_idx]
        best_final_url = best_raw_url
        if best_raw_url and "/download/" in best_raw_url:
            MAX_STAT_RETRIES = 8
            current_item_url = best_raw_url

            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/117.0.0.0 Safari/537.36",
                "Accept": "application/json",
            }

            try:
                for attempt in range(MAX_STAT_RETRIES):
                    stat_url = current_item_url.replace("/download/", "/statdownload/")
                    rand_val = str(random.randint(0, int(_time.time())))
                    stat_url += f"&.rand={rand_val}&.vrs=1"

                    # use the fetcher's aiohttp session so TLS/proxy handling matches other requests
                    try:
                        async with fetcher.session.get(stat_url, headers=headers, timeout=15) as r:
                            status = r.status
                            try:
                                sdata = await r.json(content_type=None)
                            except Exception:
                                # non-JSON or empty -> treat as failure
                                sdata = {}
                    except Exception as e:
                        LOGGER.debug(f"statdownload request error for {stat_url}: {e}")
                        sdata = {}
                        status = None

                    LOGGER.debug(f"statdownload attempt {attempt+1}: status={status}, result={sdata.get('result')}, "
                                 f"has download_url={bool(sdata.get('download_url'))}, has retry_url={bool(sdata.get('retry_url'))}")

                    if sdata.get("result") == "ok" and sdata.get("download_url"):
                        best_final_url = sdata["download_url"]
                        LOGGER.info(f"statdownload resolved (attempt {attempt+1}): {best_raw_url} -> {best_final_url}")
                        break
                    elif sdata.get("retry_url"):
                        # Server says "not ready yet", provides a new popplers URL to retry
                        current_item_url = sdata["retry_url"]
                        LOGGER.debug(f"statdownload retry_url (attempt {attempt+1}): {current_item_url}")
                        await asyncio.sleep(1.0)  # brief pause before retry
                    else:
                        LOGGER.debug(f"statdownload unexpected response for {best_raw_url}: {sdata}")
                        break
                else:
                    LOGGER.warning(f"statdownload exhausted {MAX_STAT_RETRIES} retries for {best_raw_url}")
            except Exception as e:
                LOGGER.debug(f"statdownload failed for {best_raw_url}: {e}")
                best_final_url = best_raw_url

        # assemble available_formats but only the best entry contains the resolved (CDN) URL
        available_formats = [
            (name, size, (best_final_url if idx == best_idx else raw_url))
            for idx, (name, size, raw_url) in enumerate(raw_formats)
        ]
        
        # Get best format
        best_format: Optional[tuple[str, int, str | None]] = None
        # Case 1: FLAC available, prefer it
        flac_formats = [fmt for fmt in available_formats if "flac" in fmt[0].lower()]
        if flac_formats:
            flac_formats.sort(key=lambda x: x[1], reverse=True) # sort by size
            best_format = flac_formats[0]
        
        # Case 2: Otherwise, get largest available format
        if not best_format:
            available_formats.sort(key=lambda x: x[1], reverse=True) # sort by size
            best_format = available_formats[0]
            
        if not best_format:
            LOGGER.warning(f"No valid download formats found for {resp.url}")
            continue
            
        # Store and log the best format found
        format_name, format_size, format_url = best_format
        # Derive the original release URL from the digital_item metadata
        release_url = digital_item.get("page_url") or str(resp.url)

        # determine extension from format name (always)
        fmt_lower = format_name.lower()
        if "flac" in fmt_lower:
            ext = ".flac"
        elif "mp3" in fmt_lower:
            ext = ".mp3"
        elif "wav" in fmt_lower:
            ext = ".wav"
        elif "aiff" in fmt_lower or "aif" in fmt_lower:
            ext = ".aiff"
        elif "ogg" in fmt_lower:
            ext = ".ogg"
        else:
            ext = ".bin"

        item_id = digital_item.get("item_id") or digital_item.get("slug") or str(int(_time.time()))
        save_path = PATH_OUTPUT / "downloads" / f"{item_id}" / f"{sanitize_filename(format_name)}{ext}"
        save_path.parent.mkdir(parents=True, exist_ok=True)

        # schedule download only when we have a resolved CDN URL (p4.bcbits)
        if not format_url or not format_url.startswith("https://p4.bcbits.com"):
            LOGGER.debug(f"No resolved CDN URL for best format of {resp.url}, skipping download")
            # still record the found format without a local file
            RESULTS.append((release_url, format_name, format_size, format_url, None))
        else:
            # Direct streaming download for CDN files (longer timeout + retry).
            DOWNLOAD_RETRIES = 3
            # choose a generous timeout proportional to file size (10s per MB, bounded)
            per_request_timeout = min(max(120, int(format_size / (1024*1024)) * 10), 900)

            local_path: str | None = None
            for attempt in range(1, DOWNLOAD_RETRIES + 1):
                LOGGER.debug(f"Direct download attempt {attempt}/{DOWNLOAD_RETRIES} for {format_url}")
                downloaded = await download_to_path(fetcher.session, format_url, save_path, format_hint=format_name, timeout=per_request_timeout)
                if downloaded:
                    local_path = str(downloaded)
                    LOGGER.info(f"Downloaded {format_name} to {local_path} (attempt {attempt})")
                    break
                LOGGER.warning(f"Direct download attempt {attempt} failed for {format_url}")
                await asyncio.sleep(1 + attempt * 2)

            # If direct streaming failed, fall back to scheduling via fetcher (with onerror fallback)
            if local_path is None:
                async def _onerr_download(fetcher_arg, url_arg, exc, resp_arg=None, data_arg=None, *, release_url=release_url, format_name=format_name, format_size=format_size, cdn_url=format_url, save_path=save_path):
                    LOGGER.warning(f"Download failed via fetcher for {url_arg}: {exc}. Attempting direct aiohttp fallback...")
                    downloaded = await download_to_path(fetcher_arg.session, url_arg, save_path, format_hint=format_name, timeout=per_request_timeout)
                    local_path_inner = str(downloaded) if downloaded else None
                    # update RESULTS entry
                    for i, entry in enumerate(RESULTS):
                        if entry[0] == release_url and entry[1] == format_name and entry[3] == cdn_url:
                            RESULTS[i] = (release_url, format_name, format_size, cdn_url, local_path_inner)
                            break
                    else:
                        RESULTS.append((release_url, format_name, format_size, cdn_url, local_path_inner))

                await fetcher.fetch(
                    format_url,
                    partial(onreq_download_content, save_path=save_path, release_url=release_url, format_name=format_name, format_size=format_size, cdn_url=format_url),
                    partial(_onerr_download)
                )

            # record the entry now; onreq_download_content/_onerr_download or the direct path will update local_path
            RESULTS.append((release_url, format_name, format_size, format_url, local_path))

        note = ""
        if format_url and "bandcamp.com/download" in format_url and not format_url.startswith("https://p4.bcbits.com"):
            note = " (template URL — CDN redirect not observed)"
        LOGGER.info(f"Best format for {release_url}: {format_name} ({format_size} bytes) at {format_url}{note}")
    

# //////////////////////////////////////////////////////////////
#  Bandcamp free download page
# //////////////////////////////////////////////////////////////
async def onreq_download_content(fetcher: KahRatelimitedFetcher, resp: ClientResponse, data: bytes, save_path: Path, release_url: str, format_name: str, format_size: int, cdn_url: str):
    # detect extension and preserve original filename when available
    guessed_ext = detect_extension(resp, data, str(resp.url), format_hint=format_name)
    orig_name = extract_filename_from_resp_or_url(resp, str(resp.url))
    if orig_name:
        base = sanitize_filename(Path(orig_name).stem)
        pref = save_path.parent.name or "item"
        final_path = save_path.parent / f"{pref}_{base}{guessed_ext}"
    else:
        final_path = save_path.with_suffix(guessed_ext) if guessed_ext else save_path

    final_path = ensure_unique_path(final_path)

    LOGGER.info(f"Downloaded {format_name} from {resp.url} ({len(data)} bytes); saving to {final_path}")

    local_path: str | None = None
    try:
        final_path.parent.mkdir(parents=True, exist_ok=True)
        async with aiofiles.open(final_path, "wb") as f:
            await f.write(data)
        local_path = str(final_path)
        LOGGER.info(f"Saved download to {local_path}")
    except Exception as e:
        LOGGER.error(f"Failed to write to {final_path}: {e}")

    # Update the corresponding RESULTS entry (match by release_url + cdn_url + format_name)
    for i, entry in enumerate(RESULTS):
        if entry[0] == release_url and entry[1] == format_name and entry[3] == cdn_url:
            RESULTS[i] = (release_url, format_name, format_size, cdn_url, local_path)
            break
    else:
        # fallback: append if no matching entry found
        RESULTS.append((release_url, format_name, format_size, cdn_url, local_path))



# //////////////////////////////////////////////////////////////
#  Bandcamp artist page
# //////////////////////////////////////////////////////////////
async def onreq_artist_page(fetcher: KahRatelimitedFetcher, resp: ClientResponse, data: bytes):    
    LOGGER.info(f"Successfully fetched {resp.url} ({len(data)} bytes). Processing...")
    content = BeautifulSoup(data, "lxml")

    # === Processing ===
    release_urls: list[str] = []
    
    # 1. From the data-client-items JSON blob
    music_grid = content.select_one("ol#music-grid")
    if not music_grid or not music_grid.has_attr("data-client-items"):
        LOGGER.warning(f"Could not find music grid with data-client-items for {resp.url}")
        return
    
    data_client_items = music_grid["data-client-items"]
    json_items = json.loads(str(data_client_items))

    for item in json_items:
        page_url = item.get("page_url")
        if not page_url:
            continue
        release_urls.append(f"https://{get_domain(str(resp.url))}{page_url}")
    
    # 2. From the <li class="music-grid-item"
    for li in content.select("li.music-grid-item"):
        a = li.select_one("a")
        if a and a.has_attr("href"):
            href = a["href"]
            if href.startswith("/album/") or href.startswith("/track/"):
                release_urls.append(f"https://{get_domain(str(resp.url))}{href}")
    
    # Request each release URL found on the artist page
    for url in release_urls:
        await fetcher.fetch(
            url,
            onreq_release_page,
            onerr
        )  

# ==================================================================
#  Main
# ==================================================================
if __name__ == '__main__':
    print("Starting main...")
    # ===============================================
    # Scraping
    # ===============================================

    async def main():
        LOGGER.info("Creating fetcher...")
        fetcher = await get_fetcher()

        urls = (
            "https://8to7.bandcamp.com/music",
        )
        for url in urls:
            await fetcher.fetch(
                url,
                onreq_artist_page,
                onerr
            )

        # 

        # urls = (
        #     "https://8to7.bandcamp.com/album/black-water",
        #     "https://8to7.bandcamp.com/album/split-vol-2-8-to-7",
        #     "https://8to7.bandcamp.com/track/blue-bird-groundbreaking-real-edit",
        #     "https://8to7.bandcamp.com/album/freetrack-package-vol-1"
        # )
        # for url in urls:
        #     # LOGGER.info(f"Fetching URL: {url}")
        #     await fetcher.fetch(
        #         url,
        #         onreq_release_page,
        #         onerr
        #     )
        
        await fetcher.wait_and_close()

    LOGGER.info("Running main...")
    asyncio.run(main())

    # ===============================================
    # Post processing
    # ===============================================
    LOGGER.info(f"Collected {len(RESULTS)} download link(s).")
    for release_url, fmt, size, cdn_url, local_path in RESULTS:
        LOGGER.info(f"  {release_url}  [{fmt}, {size} bytes]  ->  {cdn_url}  (saved: {local_path})")

    # Save results to JSON
    results_path = PATH_OUTPUT / "results.json"
    results_json = [
        {"release_url": r, "format": f, "size_bytes": s, "cdn_url": u, "local_path": p}
        for r, f, s, u, p in RESULTS
    ]
    results_path.write_text(json.dumps(results_json, indent=2), encoding="utf-8")
    LOGGER.info(f"Results saved to {results_path}")

    LOGGER.info("Done")