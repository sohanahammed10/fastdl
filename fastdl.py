"""FastDL - simple multi-connection download manager (IDM-style) for Windows."""
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) FastDL/1.0"
CHUNK = 64 * 1024


def fmt(n):
    if n is None or n < 0:
        return "-"
    n = float(n)
    for u in ("B", "KB", "MB", "GB"):
        if n < 1024 or u == "GB":
            return f"{n:.0f} B" if u == "B" else f"{n:.1f} {u}"
        n /= 1024


class Download:
    def __init__(self, url, folder, conns=8):
        self.url = url
        self.folder = folder
        self.conns = max(1, min(16, int(conns)))
        self.name = ""
        self.path = ""
        self.size = -1
        self.ranges = False
        self.segs = []          # [position, end]; end -1 = until EOF
        self.done = 0
        self.speed = 0.0
        self.status = "Queued"
        self.error = ""
        self.running = False
        self._stop = threading.Event()
        self._cancel = False
        self._lock = threading.Lock()
        self._fh = None
        self._threads = []

    # ---------- controls ----------
    def start(self):
        if self.running:
            return
        self.running = True
        self.error = ""
        self._cancel = False
        self._stop.clear()
        threading.Thread(target=self._run, daemon=True).start()

    def pause(self):
        if self.running:
            self._stop.set()

    def cancel(self):
        self._cancel = True
        if self.running:
            self._stop.set()
        elif self.status != "Done":
            self._cleanup()
            self.status = "Cancelled"

    # ---------- internals ----------
    def _run(self):
        try:
            if not self.path:
                self.status = "Connecting"
                self._probe()
                self._prepare()
            elif not self.ranges:
                self.done = 0
                self.segs = [[0, -1]]
            self._fh = open(self.path + ".part", "r+b")
            if not self.ranges:
                self._fh.truncate(0)
            self.status = "Downloading"
            self._threads = []
            for seg in self.segs:
                if seg[1] == -1 or seg[0] <= seg[1]:
                    t = threading.Thread(target=self._worker, args=(seg,), daemon=True)
                    t.start()
                    self._threads.append(t)
            self._monitor()
            self._close()
            if self._cancel:
                self._cleanup()
                self.status = "Cancelled"
            elif self.error:
                self.status = "Error"
            elif self._stop.is_set():
                self.status = "Paused"
            else:
                self._finish()
        except Exception as e:
            self.error = str(e) or e.__class__.__name__
            self.status = "Error"
        finally:
            self._close()
            self.running = False

    def _probe(self):
        req = urllib.request.Request(self.url, headers={"User-Agent": UA, "Range": "bytes=0-0"})
        with urllib.request.urlopen(req, timeout=20) as r:
            self.url = r.geturl()
            cr = r.headers.get("Content-Range", "")
            tail = cr.rsplit("/", 1)[-1]
            if r.status == 206 and tail.isdigit():
                self.size, self.ranges = int(tail), True
            else:
                cl = r.headers.get("Content-Length", "")
                self.size = int(cl) if cl.isdigit() else -1
                self.ranges = False
            cd = r.headers.get("Content-Disposition", "")
        m = re.search(r"filename\*=(?:UTF-8'')?([^;]+)", cd, re.I) or re.search(r'filename="?([^";]+)"?', cd, re.I)
        if m:
            raw = urllib.parse.unquote(m.group(1).strip().strip('"'))
        else:
            raw = urllib.parse.unquote(urllib.parse.urlsplit(self.url).path.rsplit("/", 1)[-1])
        self.name = re.sub(r'[\\/:*?"<>|]', "_", raw).strip() or "download.bin"

    def _prepare(self):
        os.makedirs(self.folder, exist_ok=True)
        base, ext = os.path.splitext(self.name)
        path = os.path.join(self.folder, self.name)
        k = 1
        while os.path.exists(path) or os.path.exists(path + ".part"):
            path = os.path.join(self.folder, f"{base} ({k}){ext}")
            k += 1
        self.path = path
        self.name = os.path.basename(path)
        if self.ranges and self.size > 0:
            n = max(1, min(self.conns, self.size // (1 << 20)))
            step = self.size // n
            self.segs = [[i * step, (i + 1) * step - 1 if i < n - 1 else self.size - 1] for i in range(n)]
        else:
            self.segs = [[0, -1]]
        with open(path + ".part", "wb") as f:
            if self.ranges and self.size > 0:
                f.truncate(self.size)

    def _worker(self, seg):
        tries = 0
        while not self._stop.is_set():
            if seg[1] != -1 and seg[0] > seg[1]:
                return
            try:
                headers = {"User-Agent": UA}
                if self.ranges:
                    headers["Range"] = f"bytes={seg[0]}-{seg[1]}"
                with urllib.request.urlopen(urllib.request.Request(self.url, headers=headers), timeout=30) as r:
                    if self.ranges and r.status != 206:
                        raise IOError("Server ignored range request")
                    while not self._stop.is_set():
                        data = r.read(CHUNK)
                        if not data:
                            break
                        if seg[1] != -1:
                            data = data[: seg[1] - seg[0] + 1]
                        with self._lock:
                            self._fh.seek(seg[0])
                            self._fh.write(data)
                            seg[0] += len(data)
                            self.done += len(data)
                        tries = 0
                        if seg[1] != -1 and seg[0] > seg[1]:
                            break
                if self._stop.is_set():
                    return
                if seg[1] == -1:
                    seg[1] = seg[0] - 1   # EOF reached
                    return
                if seg[0] > seg[1]:
                    return
                raise IOError("Connection closed early")
            except urllib.error.HTTPError as e:
                if 400 <= e.code < 500 and e.code != 429:
                    self._fail(f"HTTP {e.code}")
                    return
                tries += 1
                if tries > 5:
                    self._fail(f"HTTP {e.code}")
                    return
                time.sleep(min(2 * tries, 8))
            except Exception as e:
                tries += 1
                if tries > 5:
                    self._fail(str(e) or e.__class__.__name__)
                    return
                time.sleep(min(2 * tries, 8))

    def _fail(self, msg):
        self.error = msg
        self._stop.set()

    def _monitor(self):
        last, t0 = self.done, time.time()
        while any(t.is_alive() for t in self._threads):
            time.sleep(0.4)
            now = time.time()
            self.speed = (self.done - last) / max(now - t0, 1e-6)
            last, t0 = self.done, now
        self.speed = 0.0

    def _close(self):
        if self._fh:
            try:
                self._fh.close()
            except Exception:
                pass
            self._fh = None

    def _cleanup(self):
        try:
            if self.path:
                os.remove(self.path + ".part")
        except OSError:
            pass
        self.path, self.done, self.segs = "", 0, []

    def _finish(self):
        if self.ranges and any(s[0] <= s[1] for s in self.segs):
            raise IOError("Incomplete download")
        if self.size < 0:
            self.size = self.done
        os.replace(self.path + ".part", self.path)
        self.status = "Done"


# ---- GUI ----
import tkinter as tk
from tkinter import filedialog, messagebox, ttk

EXT = re.compile(r"\.(zip|rar|7z|tar|gz|bz2|xz|exe|msi|iso|dmg|apk|torrent|mp4|mkv|avi|mov|mp3|flac|wav|pdf|docx?|xlsx?|pptx?)$", re.I)


class App:
    def __init__(self, root):
        self.root = root
        root.title("FastDL - Download Manager")
        root.geometry("900x480")
        self.items, self.n = {}, 0
        self.folder = tk.StringVar(value=str(Path.home() / "Downloads"))
        self.conns = tk.IntVar(value=8)
        self.watch = tk.BooleanVar(value=True)
        self.url = tk.StringVar()
        try:
            self.last_clip = root.clipboard_get().strip()
        except tk.TclError:
            self.last_clip = ""

        top = ttk.Frame(root, padding=8)
        top.pack(fill="x")
        entry = ttk.Entry(top, textvariable=self.url)
        entry.pack(side="left", fill="x", expand=True)
        entry.bind("<Return>", lambda e: self.add())
        ttk.Button(top, text="Add URL", command=self.add).pack(side="left", padx=(6, 0))

        opt = ttk.Frame(root, padding=(8, 0))
        opt.pack(fill="x")
        ttk.Label(opt, text="Save to:").pack(side="left")
        ttk.Entry(opt, textvariable=self.folder, width=42).pack(side="left", padx=4)
        ttk.Button(opt, text="Browse", command=self.browse).pack(side="left")
        ttk.Label(opt, text="   Connections:").pack(side="left")
        ttk.Spinbox(opt, from_=1, to=16, width=4, textvariable=self.conns).pack(side="left")
        ttk.Checkbutton(opt, text="Watch clipboard", variable=self.watch).pack(side="left", padx=12)

        cols = ("name", "size", "progress", "speed", "status")
        self.tree = ttk.Treeview(root, columns=cols, show="headings", selectmode="extended")
        for c, w in zip(cols, (360, 90, 90, 100, 200)):
            self.tree.heading(c, text=c.title())
            self.tree.column(c, width=w, anchor="w")
        self.tree.pack(fill="both", expand=True, padx=8, pady=8)
        self.tree.bind("<Double-1>", lambda e: self.open_file())

        bar = ttk.Frame(root, padding=(8, 0, 8, 8))
        bar.pack(fill="x")
        for text, fn in (("Pause", self.pause), ("Resume", self.resume), ("Cancel", self.cancel),
                         ("Remove", self.remove), ("Open folder", self.open_folder)):
            ttk.Button(bar, text=text, command=fn).pack(side="left", padx=(0, 6))

        self.refresh()
        self.poll_clip()

    def sel(self):
        return [(i, self.items[i]) for i in self.tree.selection() if i in self.items]

    def browse(self):
        d = filedialog.askdirectory(initialdir=self.folder.get())
        if d:
            self.folder.set(d)

    def add(self, url=None):
        url = (url or self.url.get()).strip()
        if not url.lower().startswith(("http://", "https://")):
            messagebox.showwarning("FastDL", "Please enter a valid http/https link.")
            return
        d = Download(url, self.folder.get(), self.conns.get())
        iid = str(self.n)
        self.n += 1
        self.items[iid] = d
        self.tree.insert("", "end", iid=iid, values=(url, "-", "0%", "-", "Queued"))
        d.start()
        self.url.set("")

    def pause(self):
        for _, d in self.sel():
            d.pause()

    def resume(self):
        for _, d in self.sel():
            if d.status in ("Paused", "Error", "Cancelled"):
                d.start()

    def cancel(self):
        for _, d in self.sel():
            d.cancel()

    def remove(self):
        for iid, d in self.sel():
            if d.status != "Done":
                d.cancel()
            self.tree.delete(iid)
            del self.items[iid]

    def open_folder(self):
        s = self.sel()
        path = os.path.dirname(s[0][1].path) if s and s[0][1].path else self.folder.get()
        if hasattr(os, "startfile") and os.path.isdir(path):
            os.startfile(path)

    def open_file(self):
        s = self.sel()
        if s and s[0][1].status == "Done" and hasattr(os, "startfile"):
            os.startfile(s[0][1].path)

    def refresh(self):
        for iid, d in list(self.items.items()):
            if d.size > 0:
                pct = f"{min(100, d.done * 100 // d.size)}%"
            else:
                pct = fmt(d.done) if d.done else "-"
            status = d.status + (f": {d.error[:50]}" if d.status == "Error" else "")
            speed = fmt(d.speed) + "/s" if d.status == "Downloading" else "-"
            self.tree.item(iid, values=(d.name or d.url, fmt(d.size), pct, speed, status))
        self.root.after(500, self.refresh)

    def poll_clip(self):
        if self.watch.get():
            try:
                t = self.root.clipboard_get().strip()
            except tk.TclError:
                t = ""
            if t != self.last_clip:
                self.last_clip = t
                if re.match(r"^https?://\S+$", t) and EXT.search(urllib.parse.urlsplit(t).path):
                    self.root.deiconify()
                    self.root.lift()
                    if messagebox.askyesno("FastDL", f"Download this link?\n\n{t[:200]}"):
                        self.add(t)
        self.root.after(1000, self.poll_clip)


def main():
    root = tk.Tk()
    App(root)
    root.mainloop()


if __name__ == "__main__":
    main()
