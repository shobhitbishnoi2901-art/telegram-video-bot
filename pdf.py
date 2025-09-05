"""
Telegram HTML -> Video/PDF downloader & uploader bot
Features:
- Accept only .html files
- Extract videos, PDFs, others (many patterns)
- Use yt-dlp to download videos (select >=360p when possible)
- Show counts, confirm start, stream download->upload to Telegram
- Live per-item progress (throttled). /stop to cancel current queue.
- Large timeouts to avoid httpx timeouts
"""
from __future__ import annotations
import os
import re
import time
import asyncio
import tempfile
import datetime
import logging
from typing import List, Tuple, Dict, Any, Optional
from concurrent.futures import ThreadPoolExecutor

import yt_dlp
from bs4 import BeautifulSoup
from telegram import Update, InputFile
from telegram.ext import Application, CommandHandler, MessageHandler, filters, ContextTypes
from telegram.request import HTTPXRequest

# ---------------- CONFIG ----------------
BOT_TOKEN = "8444235318:AAGUJx5x8oNdFpBksH8rn9DKFo6kn5o_5CA"   # <<--- put your token here
MAX_CONCURRENT_DOWNLOADS = 1   # keep 1 for reliability; increase if you know your host can handle
STATUS_THROTTLE = 0.8         # seconds between message edits to avoid rate limits
YTDLP_FORMAT = "bestvideo[height>=360]+bestaudio/best[height>=360]/best"  # prefer >=360p
TEMP_DIR = os.environ.get("TMPDIR") or tempfile.gettempdir()

# long/infinite timeouts to avoid httpx write/read timeouts for large uploads
request = HTTPXRequest(connect_timeout=None, read_timeout=None, write_timeout=None, pool_timeout=None)

# Application
app = Application.builder().token(BOT_TOKEN).request(request).build()

# logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# per-chat run-state for /stop handling
chat_run_state: Dict[int, Dict[str, Any]] = {}

# ---------------- Helpers: extract links & titles ----------------
VIDEO_EXT_RE = re.compile(r'\.(mp4|mkv|webm|m4v|mov|flv)(?:[?#]|$)', re.IGNORECASE)
PDF_EXT_RE = re.compile(r'\.pdf(?:[?#]|$)', re.IGNORECASE)

def now_date_str() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d")

def safe_name(s: str, maxlen: int = 150) -> str:
    s = re.sub(r'[\x00-\x1f<>:"/\\|?*\']+', '_', s)
    return s.strip()[:maxlen] or "file"

def find_urls_in_js(text: str) -> List[str]:
    # rough find of quoted URLs inside JS
    return re.findall(r'["\'](https?://[^"\']+?)["\']', text)

def extract_items_from_html(html: str, base_url: Optional[str] = None) -> Tuple[List[Tuple[str,str]], List[Tuple[str,str]], List[Tuple[str,str]]]:
    """
    Return (videos, pdfs, others) lists of (url, title_hint)
    This is best-effort: checks <video>, <source>, <a href>, <iframe src>, data-src and JS.
    """
    soup = BeautifulSoup(html, "html.parser")
    videos = []
    pdfs = []
    others = []

    # <video src>, <video><source src>
    for v in soup.find_all("video"):
        t = v.get("title") or v.get("aria-label") or ""
        src = v.get("src")
        if src:
            videos.append((src, t))
        for s in v.find_all("source"):
            src2 = s.get("src")
            if src2:
                videos.append((src2, t))

    # <a href>
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        text = a.get_text(strip=True) or ""
        if PDF_EXT_RE.search(href):
            pdfs.append((href, text))
        elif VIDEO_EXT_RE.search(href):
            videos.append((href, text))
        else:
            # some links might be video pages (youtube, vimeo...), treat those as videos for yt-dlp
            if "youtube.com" in href or "youtu.be" in href or "vimeo.com" in href or "drive.google.com" in href:
                videos.append((href, text))
            else:
                others.append((href, text))

    # <iframe src>
    for ifr in soup.find_all("iframe", src=True):
        src = ifr["src"].strip()
        text = ifr.get("title") or ""
        # many iframes are embeds (youtube etc.)
        if "youtube" in src or "vimeo" in src or VIDEO_EXT_RE.search(src):
            videos.append((src, text))
        elif PDF_EXT_RE.search(src):
            pdfs.append((src, text))
        else:
            others.append((src, text))

    # data-src / data-href attributes
    for tag in soup.find_all(attrs=True):
        for attr in ("data-src", "data-href", "data-video", "data-url"):
            if tag.has_attr(attr):
                val = tag[attr].strip()
                if PDF_EXT_RE.search(val):
                    pdfs.append((val, tag.get_text(strip=True) or ""))
                elif VIDEO_EXT_RE.search(val) or any(k in val for k in ("youtube.com","vimeo.com","drive.google.com")):
                    videos.append((val, tag.get_text(strip=True) or ""))

    # try to find URLs inside scripts
    for script in soup.find_all("script"):
        if script.string:
            for url in find_urls_in_js(script.string):
                if PDF_EXT_RE.search(url):
                    pdfs.append((url, ""))
                elif VIDEO_EXT_RE.search(url) or "youtube" in url or "vimeo" in url:
                    videos.append((url, ""))

    # dedupe preserving order
    def dedupe(items):
        seen = set(); out=[]
        for u,t in items:
            if not u: continue
            if base_url and u.startswith("//"):
                u = "https:" + u
            if u in seen: continue
            seen.add(u); out.append((u,t or ""))
        return out

    return dedupe(videos), dedupe(pdfs), dedupe(others)

# ---------------- YT-DLP download wrapper (blocking) ----------------
class YTDLPDownloader:
    def __init__(self, out_dir: str = TEMP_DIR, format_selector: str = YTDLP_FORMAT):
        self.out_dir = out_dir
        self.format_selector = format_selector

    def download(self, url: str, title_hint: str, progress_hook=None) -> Tuple[str, int]:
        """
        Download the media using yt-dlp. Returns (filepath, size_bytes)
        This runs synchronously (should be called from a thread executor).
        """
        safe_hint = safe_name(title_hint)[:80]
        outtmpl = os.path.join(self.out_dir, f"{safe_hint} - %(id)s.%(ext)s")
        ydl_opts = {
            "format": self.format_selector,
            "outtmpl": outtmpl,
            "noprogress": True,
            "quiet": True,
            "no_warnings": True,
            "continuedl": True,
            "retries": 3,
            "socket_timeout": 300,
            "nopart": False,
        }
        if progress_hook:
            ydl_opts["progress_hooks"] = [lambda d: progress_hook(d) if d else None]

        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=True)
            # prepare filename
            fn = ydl.prepare_filename(info)
            if os.path.exists(fn):
                return fn, os.path.getsize(fn)
            # fallback: try to find file in out_dir by id
            media_id = info.get("id")
            for f in os.listdir(self.out_dir):
                if media_id and media_id in f:
                    candidate = os.path.join(self.out_dir, f)
                    if os.path.isfile(candidate):
                        return candidate, os.path.getsize(candidate)
            raise FileNotFoundError("yt-dlp finished but file not found")

# ---------------- Telegram helper: progress edits & uploads ----------------
async def safe_edit(bot_ctx, chat_id: int, message_id: int, text: str):
    try:
        await bot_ctx.bot.edit_message_text(chat_id=chat_id, message_id=message_id, text=text)
    except Exception:
        # ignore edit failures (rate limits)
        pass

# ---------------- Core: process queue ----------------
async def process_html_file(chat_id: int, html_text: str, update_obj: Update, context: ContextTypes.DEFAULT_TYPE):
    # parse
    videos, pdfs, others = extract_items_from_html(html_text)
    total_videos = len(videos); total_pdfs = len(pdfs); total_others = len(others)
    # initialize run-state for this chat
    state = chat_run_state.setdefault(chat_id, {"stop": False, "completed_videos":0, "completed_pdfs":0})
    state["stop"] = False

    # initial summary message
    status_msg = await update_obj.message.reply_text(
        f"Found: {total_videos} videos, {total_pdfs} PDFs, {total_others} others.\nStarting queue...\nSend /stop to cancel."
    )

    # if nothing to do
    if total_videos + total_pdfs + total_others == 0:
        await safe_edit(context, chat_id, status_msg.message_id, "No downloadable items found in HTML.")
        return

    # we'll process videos first, then PDFs (you said both - number-wise; here videos then pdfs)
    ytdl = YTDLPDownloader(out_dir=TEMP_DIR)
    loop = asyncio.get_event_loop()
    executor = ThreadPoolExecutor(max_workers=MAX_CONCURRENT_DOWNLOADS)

    def make_progress_cb(chat_id_local, msg_id, idx, title):
        last = {"t":0}
        def hook(d: dict):
            # yt-dlp progress hook runs in thread
            now = time.time()
            if now - last["t"] < STATUS_THROTTLE:
                return
            last["t"] = now
            downloaded = d.get("downloaded_bytes") or 0
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            status = d.get("status")
            pct = f"{(downloaded/total*100):.1f}%" if total else f"{downloaded//1024}KB"
            text = f"{idx}. {title}\nStatus: {status} | {pct}"
            # schedule async edit
            asyncio.run_coroutine_threadsafe(safe_edit(context, chat_id_local, msg_id, text), loop)
        return hook

    idx = 0
    # process videos (sequentially to be safe)
    for i, (url, title_hint) in enumerate(videos, start=1):
        if state.get("stop"):
            break
        idx += 1
        title = title_hint or url
        display_title = safe_name(title)[:60] + f" ({now_date_str()})"
        # show starting message for this item
        item_msg = await update_obj.message.reply_text(f"{idx}. {display_title}\nStarting download...")
        # download in thread with progress hook
        progress_hook = make_progress_cb(chat_id, item_msg.message_id, idx, safe_name(title)[:60])
        try:
            fut = loop.run_in_executor(executor, lambda: ytdl.download(url, title, progress_hook))
            filepath, size = await fut
        except Exception as e:
            await safe_edit(context, chat_id, item_msg.message_id, f"{idx}. {safe_name(title)}\n❌ Download failed: {e}")
            continue

        # upload
        try:
            await safe_edit(context, chat_id, item_msg.message_id, f"{idx}. {safe_name(title)}\nUploading ({size//1024} KB)...")
            # upload as document (safer for large files)
            with open(filepath, "rb") as fh:
                await context.bot.send_document(chat_id=chat_id, document=InputFile(fh, filename=os.path.basename(filepath)),
                                                caption=f"{safe_name(title)} - {now_date_str()}")
            await safe_edit(context, chat_id, item_msg.message_id, f"{idx}. {safe_name(title)}\n✅ Done")
            state["completed_videos"] = state.get("completed_videos",0) + 1
        except Exception as e:
            await safe_edit(context, chat_id, item_msg.message_id, f"{idx}. {safe_name(title)}\n❌ Upload failed: {e}")
        finally:
            # cleanup temp file
            try:
                os.unlink(filepath)
            except Exception:
                pass

    # process PDFs (simple requests stream)
    for i, (url, title_hint) in enumerate(pdfs, start=1):
        if state.get("stop"):
            break
        idx += 1
        title = title_hint or url
        display_title = safe_name(title)[:60] + f" ({now_date_str()})"
        item_msg = await update_obj.message.reply_text(f"{idx}. {display_title}\nStarting PDF download...")
        try:
            # download to temp
            r = yt_dlp.utils.std_headers  # reuse headers if needed (just a placeholder)
            # use requests streaming
            import requests
            with requests.get(url, stream=True, timeout=300) as resp:
                resp.raise_for_status()
                tmpf = tempfile.NamedTemporaryFile(delete=False, suffix=".pdf")
                for chunk in resp.iter_content(chunk_size=1024*1024):
                    if chunk:
                        tmpf.write(chunk)
                tmpf.close()
                filepath = tmpf.name
            # upload
            with open(filepath, "rb") as fh:
                await context.bot.send_document(chat_id=chat_id, document=InputFile(fh, filename=os.path.basename(filepath)),
                                                caption=f"{safe_name(title)} - {now_date_str()}")
            await safe_edit(context, chat_id, item_msg.message_id, f"{idx}. {safe_name(title)}\n✅ Done")
            state["completed_pdfs"] = state.get("completed_pdfs",0) + 1
        except Exception as e:
            await safe_edit(context, chat_id, item_msg.message_id, f"{idx}. {safe_name(title)}\n❌ PDF failed: {e}")
        finally:
            try:
                os.unlink(filepath)
            except Exception:
                pass

    # finished or stopped
    if state.get("stop"):
        await update_obj.message.reply_text(
            f"⛔ Download stopped by user.\nVideos done: {state.get('completed_videos',0)}/{total_videos}\nPDFs done: {state.get('completed_pdfs',0)}/{total_pdfs}"
        )
    else:
        await update_obj.message.reply_text(
            f"🎉 All done.\nVideos: {state.get('completed_videos',0)}/{total_videos}\nPDFs: {state.get('completed_pdfs',0)}/{total_pdfs}"
        )

# ---------------- Command & message handlers ----------------
async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("Send me a .html file containing your course notes (videos & PDFs). I will extract and upload them here. Use /stop to cancel running queue.")

async def stop_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    st = chat_run_state.setdefault(chat_id, {"stop": False})
    st["stop"] = True
    await update.message.reply_text("⛔ Stop requested. Current item will finish; queue will be cancelled shortly.")

async def html_file_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    doc = update.message.document
    if not doc:
        await update.message.reply_text("Please send a .html file.")
        return
    if not doc.file_name.lower().endswith(".html"):
        await update.message.reply_text("Please send a .html file (extension .html).")
        return
    # download the html
    f = await doc.get_file()
    html_b = await f.download_as_bytearray()
    html_text = html_b.decode(errors="ignore")
    await process_html_file(update.effective_chat.id, html_text, update, context)

# register handlers
app.add_handler(CommandHandler("start", start_cmd))
app.add_handler(CommandHandler("stop", stop_cmd))
app.add_handler(MessageHandler(filters.Document.FileExtension("html"), html_file_handler))

# ---------------- run ----------------
if __name__ == "__main__":
    if BOT_TOKEN.startswith("REPLACE") or "REPLACE" in BOT_TOKEN:
        print("Please set BOT_TOKEN variable in the script and restart.")
    else:
        print("Bot starting...")
        app.run_polling(timeout=None, drop_pending_updates=True)













