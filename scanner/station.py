"""The station web app (Section 5, M2): one FastAPI process serving the station page.

A worker thread reads the camera, runs the still detector and the matcher, and feeds the session;
the page gets the state over a WebSocket (`/ws`) and sends key actions back; the camera view is
an MJPEG stream (`/stream.mjpg`) with the detected outline drawn on.

    MTG_MODE=dev python -m scanner.station --camera files:dev/decks/NEO-40

It listens on 127.0.0.1 only unless --host is given (M3 opens it to the home network). There is
no login: any page that reaches it has full control.
"""

import argparse
import asyncio
import os
import sys
import threading
import time
from collections import deque
from typing import Any, Callable, Dict, List, Optional

import cv2
import numpy as np

from scanner import CONFIG_PATH, camera as camera_mod, detect, load_config, match, still, timing
from scanner.confirm_log import ConfirmLog
from scanner.session import CLOSED, Session, SessionError, build_catalog, open_session, recent_sets

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
PREVIEW_WIDTH = 640
PREVIEW_QUALITY = 70
SEARCH_LIMIT = 12

# Default key map (config/scanner.toml [keys] overrides it): browser event.code -> action.
DEFAULT_KEYS: Dict[str, str] = {
    **{f"Numpad{d}": f"digit:{d}" for d in range(10)},
    "NumpadEnter": "confirm", "Enter": "confirm",
    "NumpadMultiply": "next", "NumpadDivide": "foil", "NumpadSubtract": "undo",
    "NumpadAdd": "aside", "NumpadDecimal": "clear",
    "Backspace": "backspace", "Tab": "search", "Escape": "cancel",
}
ACTIONS = {"confirm", "next", "foil", "undo", "aside", "clear", "backspace", "cancel", "search"}

COLOURS = {still.SETTLED: (80, 220, 80), still.WAITING: (80, 220, 80), still.HELD: (0, 190, 255),
           still.MOVING: (0, 190, 255)}


def key_map(config: Dict[str, Any]) -> Dict[str, str]:
    """The numpad key map: defaults, overridden by [keys] (event.code = "action")."""
    keys = dict(DEFAULT_KEYS)
    for code, action in (config.get("keys") or {}).items():
        if action in ("", "none"):
            keys.pop(code, None)
        else:
            keys[code] = str(action)
    return keys


def fold(text: str) -> str:
    from station.import_live_inventory import name_sort_key
    return name_sort_key(text)


class Station:
    """Camera, still detector, matcher and session, behind one lock."""

    def __init__(self, camera: camera_mod.Camera, config: Optional[Dict[str, Any]] = None,
                 sessions_dir: Optional[str] = None, log_dir: Optional[str] = None,
                 intake_dir: Optional[str] = None, mode_name: str = "dev",
                 catalog_builder: Callable[[str], Dict[str, Any]] = build_catalog,
                 index_loader: Optional[Callable[[str, str], match.SetIndex]] = None,
                 preparer: Optional[Callable[..., Any]] = None, use_image_cache: bool = True) -> None:
        from station import mode
        self.config = config if config is not None else load_config()
        self.camera = camera
        self.mode = mode_name
        self.sessions_dir = sessions_dir or mode.data_dir("sessions")
        self.intake_dir = intake_dir or mode.data_dir("intake")
        self.log = ConfirmLog(log_dir or mode.data_dir("scanner"))
        self.detect_settings = detect.DetectSettings.from_config(self.config)
        self.still = still.StillDetector(still.StillSettings.from_config(self.config))
        self.method = self.config.get("match", {}).get("method", "phash16-v1")
        self.keys = key_map(self.config)
        self.catalog_builder = catalog_builder
        self.index_loader = index_loader
        self.preparer = preparer
        self.use_image_cache = use_image_cache
        self.lock = threading.RLock()
        self.session: Optional[Session] = None
        self.matcher: Optional[match.Matcher] = None
        self.resumable: Optional[Session] = open_session(self.sessions_dir)
        self.starting: Optional[Dict[str, Any]] = None
        self.phase = still.EMPTY
        self.frame_number = 0
        self.camera_ended = False
        self.corners: Optional[np.ndarray] = None
        self.preview: Optional[bytes] = None
        self.preview_version = 0
        self.message: Optional[Dict[str, Any]] = None
        self.version = 0
        self._pending_images: Dict[str, Any] = {}
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        # Speed test (M3a): step durations, and when the last few frames arrived, so the time from
        # the first frame of a still run to the match on screen can be measured.
        self.timings = timing.Timings()
        self._frame_times: deque = deque(maxlen=max(1, self.still.settings.still_frames))

    # ------------------------------------------------------------------ change tracking

    def _changed(self) -> None:
        self.version += 1

    def _say(self, text: Optional[str], level: str = "info") -> None:
        if text:
            self.message = {"text": text, "level": level, "at": time.time()}

    # ------------------------------------------------------------------ camera worker

    def step(self) -> bool:
        """Processes one camera frame. Returns False when there is no frame: the camera has no
        more, or a replayed deck is waiting for a session to scan."""
        if self.camera.replay:
            with self.lock:
                scanning = self.session is not None and self.session.state != CLOSED
                # Like an operator waiting with the next card on the mat: a replayed deck stops
                # on a held card until the pending one is dealt with.
                waiting = scanning and self.phase == still.HELD and self.session.pending is not None
            if not scanning or waiting:
                self._frame_times.clear()   # a pause is not camera time (speed test)
                return False
        frame = self.camera.read()
        if frame is None:
            if not self.camera_ended:
                with self.lock:
                    self.camera_ended = True
                    self._changed()
            return False
        t0 = time.perf_counter()
        if self._frame_times:
            self.timings.add("frame_interval", t0 - self._frame_times[-1])
        self._frame_times.append(t0)
        det = detect.analyse(frame.image, self.detect_settings)
        self.timings.add("detect", time.perf_counter() - t0)
        with self.lock:
            ready = self.matcher is not None and self.session is not None \
                and self.session.state != CLOSED and self.session.pending is None
            before = self.phase
            self.phase = self.still.update(det, ready)
            self.frame_number = frame.number
            self.corners = det.corners
            if self.phase == still.SETTLED:
                self._match(frame, det, fresh=before != still.HELD)
            if self.phase != before:
                self._changed()
        t1 = time.perf_counter()
        self._make_preview(frame.image, det.corners)
        now = time.perf_counter()
        self.timings.add("preview", now - t1)
        self.timings.add("frame_work", now - t0)
        return True

    def _match(self, frame: camera_mod.Frame, det: detect.Detection, fresh: bool = True) -> None:
        t0 = time.perf_counter()
        crop = detect.warp_card(frame.image, det.corners)
        t1 = time.perf_counter()
        result = self.matcher.match_card(crop, det.corners)
        t2 = time.perf_counter()
        self.timings.add("warp", t1 - t0)
        self.timings.add("hash_rank", t2 - t1)
        # From the first frame of the still run (when the card stopped) to the match. A card held
        # behind a pending one settled long before; it is matched once the station is ready.
        if fresh and len(self._frame_times) == self._frame_times.maxlen:
            self.timings.add("settle_to_match", t2 - self._frame_times[0])
        cands = [(c.scryfall_id, c.distance) for c in result.candidates]
        if self.session.set_pending(result.status, cands, result.gap, frame.number):
            self._pending_images = {"frame": frame.number, "crop": crop, "image": frame.image}
            self.session.save()

    def _make_preview(self, image: np.ndarray, corners: Optional[np.ndarray]) -> None:
        h, w = image.shape[:2]
        scale = PREVIEW_WIDTH / w
        small = cv2.resize(image, (PREVIEW_WIDTH, round(h * scale)), interpolation=cv2.INTER_AREA)
        if corners is not None:
            colour = COLOURS.get(self.phase, (0, 190, 255))
            pts = (corners * scale).astype(np.int32).reshape(-1, 1, 2)
            cv2.polylines(small, [pts], True, colour, 2, cv2.LINE_AA)
        ok, buf = cv2.imencode(".jpg", small, [cv2.IMWRITE_JPEG_QUALITY, PREVIEW_QUALITY])
        if ok:
            with self.lock:
                self.preview = buf.tobytes()
                self.preview_version += 1

    def run(self) -> None:
        """Worker loop: steps the camera until stopped (idles once a file camera has ended)."""
        while not self._stop.is_set():
            try:
                if not self.step():
                    time.sleep(0.1)
            except Exception as e:  # keep the station up; show the error
                with self.lock:
                    self._say(f"Camera error: {e}", "error")
                    self._changed()
                time.sleep(0.5)

    def start(self) -> None:
        self._thread = threading.Thread(target=self.run, name="station-camera", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
        self.camera.close()

    # ------------------------------------------------------------------ sessions

    def _load_matcher(self, set_code: str, progress: Callable[[int, int], None]) -> None:
        loader = self.index_loader
        if loader is None:
            from scanner import hashes
            loader = hashes.load_set_index
        index = loader(set_code, self.method)
        if len(index) == 0:
            preparer = self.preparer
            if preparer is None:
                from scanner import hashes
                preparer = hashes.prepare_set
            preparer(set_code, methods=(self.method,), use_cache=self.use_image_cache, progress=progress)
            index = loader(set_code, self.method)
        if len(index) == 0:
            raise SessionError(f"{set_code} has no reference hashes and they could not be prepared.")
        self.matcher = match.Matcher(index, self.config)

    def _starting(self, stage: str, done: int = 0, total: int = 0, error: Optional[str] = None) -> None:
        with self.lock:
            self.starting = {"stage": stage, "done": done, "total": total, "error": error}
            self._changed()

    def start_session(self, set_code: str, resume: bool = False) -> None:
        """Builds the catalog and loads (or prepares) the hashes, then starts scanning. Blocking:
        the web app runs it in a thread and the page follows `starting`."""
        set_code = set_code.strip().upper()
        try:
            if resume:
                sess = self.resumable
                if sess is None:
                    raise SessionError("No session to resume.")
                set_code = sess.set_code
                if sess.is_stale():
                    self._starting("prices")
                    built = self.catalog_builder(set_code)
                    changed = sess.refresh_prices(built["catalog"], built.get("feed_as_of"))
                    sess.save()
                    self._say(f"Prices refreshed ({changed} changed; hand-edited prices kept).")
            else:
                if self.resumable is not None:
                    raise SessionError("A session is open: resume it or close it first.")
                self._starting("catalog")
                built = self.catalog_builder(set_code)
                sess = None
            self._starting("hashes")
            self._load_matcher(set_code, lambda d, t: self._starting("hashes", d, t))
            with self.lock:
                if sess is None:
                    sess = Session.create(set_code, built["printings"], built["catalog"], self.sessions_dir,
                                          built.get("feed_as_of"))
                self.session = sess
                self.resumable = None
                self.starting = None
                self._pending_images = {}
                self.still.rearm()
                self._changed()
        except Exception as e:
            self._starting("error", error=str(e))

    def close_resumable(self) -> None:
        with self.lock:
            if self.resumable is None:
                raise SessionError("No open session.")
            self.resumable.close_unlisted()
            self.resumable.save()
            self.resumable = None
            self._changed()

    def leave_session(self) -> None:
        """Back to the start screen (after finishing or closing)."""
        with self.lock:
            self.session = None
            self.matcher = None
            self.starting = None
            self.resumable = open_session(self.sessions_dir)
            self._changed()

    # ------------------------------------------------------------------ actions

    def _require_session(self) -> Session:
        if self.session is None:
            raise SessionError("No session.")
        return self.session

    def _logged(self, result: Dict[str, Any]) -> None:
        event = result.get("event")
        if not event:
            return
        sess = self._require_session()
        if event["action"] in ("confirm", "aside"):
            imgs = self._pending_images if self._pending_images.get("frame") == event.get("frame") else {}
            if imgs:
                event.update(self.log.save_images(sess.id, imgs["frame"], imgs.get("crop"), imgs.get("image"),
                                                  self.detect_settings.detect_width))
            self._pending_images = {}
        event["method"] = self.method
        self.log.append(event)

    def action(self, name: str) -> Dict[str, Any]:
        """Applies one key action (`digit:3`, `confirm`, `next`, ...)."""
        with self.lock:
            sess = self._require_session()
            if name.startswith("digit:"):
                res = sess.digit(name.split(":", 1)[1])
            elif name in ("confirm", "next", "foil", "undo", "aside", "clear", "backspace", "cancel"):
                res = {"confirm": sess.confirm, "next": sess.next_candidate, "foil": sess.toggle_foil,
                       "undo": sess.undo, "aside": sess.aside, "clear": sess.clear,
                       "backspace": sess.backspace, "cancel": sess.cancel}[name]()
                if name == "cancel" and res["ok"]:
                    self._pending_images = {}
            else:
                raise SessionError(f"Unknown action {name!r}.")
            self._logged(res)
            level = "warn" if res["entry"] and res["entry"].get("warning") else ("info" if res["ok"] else "warn")
            self._say(res["message"], level)
            sess.save()
            self._changed()
            return res

    def pick(self, scryfall_id: str, finish: Optional[str] = None) -> Dict[str, Any]:
        with self.lock:
            sess = self._require_session()
            res = sess.pick(scryfall_id, finish)
            self._logged(res)
            self._say(res["message"] or (f"Picked {res['entry']['name']}." if res["ok"] else None),
                      "warn" if not res["ok"] or res["message"] else "info")
            sess.save()
            self._changed()
            return res

    def search(self, query: str) -> List[Dict[str, Any]]:
        """The session set's printings matching a collector number and/or name words."""
        with self.lock:
            sess = self._require_session()
            words = fold(query).split()
            out = []
            for sid, p in sess.data["printings"].items():
                name, number = fold(p["name"]), str(p["number"]).lower()
                if all((w.isdigit() and number.startswith(w)) or (not w.isdigit() and w in name)
                       or number == w for w in words):
                    out.append(sid)
            from station.import_live_inventory import collector_number_sort_key
            out.sort(key=lambda s: (fold(sess.printing(s)["name"]),
                                    collector_number_sort_key(sess.printing(s)["number"])))
            return [{**sess.card_view(s, "NF"), "foil_sold": sess.row(s, "FO") is not None}
                    for s in out[:SEARCH_LIMIT]]

    # ------------------------------------------------------------------ state for the page

    def _entry_view(self, sess: Session, e: Dict[str, Any]) -> Dict[str, Any]:
        price = sess.price_cents(e["scryfall_id"], e["finish"]) if e["scryfall_id"] else None
        return {**e, "price_cents": price, "image": sess.printing(e["scryfall_id"]).get("image", "")
                if e["scryfall_id"] else ""}

    def state(self) -> Dict[str, Any]:
        with self.lock:
            out: Dict[str, Any] = {
                "mode": self.mode, "version": self.version, "phase": self.phase,
                "camera": {"frame": self.frame_number, "ended": self.camera_ended},
                "starting": self.starting, "message": self.message, "keys": self.keys,
                "resume": None, "recent_sets": recent_sets(self.sessions_dir), "session": None,
            }
            if self.resumable is not None:
                r = self.resumable
                out["resume"] = {"id": r.id, "set_code": r.set_code, "entries": len(r.entries),
                                 "totals": r.totals(), "stale": r.is_stale()}
            sess = self.session
            if sess is not None:
                pending = None
                if sess.pending:
                    p = sess.pending
                    fin = sess.finish()
                    pending = {"status": p["status"], "gap": p["gap"], "foil": p["foil"], "frame": p["frame"],
                               "highlight": p["highlight"], "stepped": p["stepped"], "candidates": [
                                   {**sess.card_view(c["scryfall_id"], fin), "distance": c["distance"]}
                                   for c in p["candidates"]]}
                held = self.phase == still.HELD and sess.pending is not None
                out["session"] = {
                    "id": sess.id, "set_code": sess.set_code, "state": sess.state,
                    "typed": sess.data["typed"], "quantity": sess.quantity(), "pending": pending,
                    "held": held, "totals": sess.totals(), "priced_at": sess.data["priced_at"],
                    "recent": [self._entry_view(sess, e) for e in sess.entries[-5:]][::-1],
                    "sheet": sess.data.get("sheet"),
                }
            return out

    def review(self) -> Dict[str, Any]:
        with self.lock:
            sess = self._require_session()
            flags = {f.entry_id: f.message for f in sess.shelf_flags()}
            entries = [dict(self._entry_view(sess, e), flag=flags.get(e["id"])) for e in sess.entries]
            return {"state": sess.state, "totals": sess.totals(),
                    "confirmed": [e for e in entries if e["kind"] == "confirm"],
                    "aside": [e for e in entries if e["kind"] == "aside"],
                    "flags": len(flags)}


# ---------------------------------------------------------------------- web app


def create_app(station: Station, run_worker: bool = True):
    """The FastAPI app around a Station."""
    from contextlib import asynccontextmanager

    from fastapi import Body, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
    from fastapi.responses import FileResponse, StreamingResponse
    from fastapi.staticfiles import StaticFiles

    @asynccontextmanager
    async def lifespan(app):
        if run_worker:
            station.start()
        yield
        if run_worker:
            station.stop()

    app = FastAPI(title="MTG scanning station", lifespan=lifespan)
    app.state.station = station
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    def guarded(fn, *args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except SessionError as e:
            raise HTTPException(status_code=409, detail=str(e))

    @app.get("/")
    def index():
        return FileResponse(os.path.join(STATIC_DIR, "index.html"))

    @app.get("/api/state")
    def get_state():
        return station.state()

    @app.post("/api/session")
    def post_session(body: Dict[str, Any] = Body(...)):
        resume = bool(body.get("resume"))
        set_code = str(body.get("set_code") or "")
        if not resume and not set_code.strip():
            raise HTTPException(status_code=400, detail="Type a set code.")
        with station.lock:
            if station.starting and station.starting.get("stage") != "error":
                raise HTTPException(status_code=409, detail="A session is already starting.")
            station.starting = {"stage": "catalog", "done": 0, "total": 0, "error": None}
            station._changed()
        threading.Thread(target=station.start_session, args=(set_code, resume), daemon=True).start()
        return {"ok": True}

    @app.post("/api/session/close")
    def close_session():
        guarded(station.close_resumable)
        return {"ok": True}

    @app.post("/api/session/leave")
    def leave_session():
        station.leave_session()
        return {"ok": True}

    @app.post("/api/action")
    def post_action(body: Dict[str, Any] = Body(...)):
        res = guarded(station.action, str(body.get("action", "")))
        return {"ok": res["ok"], "message": res["message"]}

    @app.get("/api/search")
    def get_search(q: str = ""):
        return guarded(station.search, q)

    @app.post("/api/pick")
    def post_pick(body: Dict[str, Any] = Body(...)):
        res = guarded(station.pick, str(body.get("scryfall_id", "")), body.get("finish"))
        return {"ok": res["ok"], "message": res["message"]}

    @app.get("/api/review")
    def get_review():
        return guarded(station.review)

    def _review_change(fn, *args, **kwargs):
        with station.lock:
            sess = guarded(station._require_session)
            guarded(fn, sess, *args, **kwargs)
            sess.save()
            station._changed()
        return station.review()

    @app.post("/api/entry/{entry_id}")
    def post_entry(entry_id: int, body: Dict[str, Any] = Body(...)):
        def edit(sess: Session):
            sess.edit_entry(entry_id, body.get("scryfall_id"), body.get("finish"), body.get("quantity"))
            if body.get("price_cents") is not None:
                e = sess.entry(entry_id)
                sess.set_price(e["scryfall_id"], e["finish"], int(body["price_cents"]))
        return _review_change(edit)

    @app.delete("/api/entry/{entry_id}")
    def delete_entry(entry_id: int):
        return _review_change(lambda sess: sess.remove_entry(entry_id))

    @app.post("/api/review/done")
    def review_done():
        return _review_change(lambda sess: sess.mark_reviewed())

    @app.post("/api/finish")
    def finish():
        with station.lock:
            sess = guarded(station._require_session)
            path = guarded(sess.finish_session, station.intake_dir)
            sess.save()
            station._changed()
        return {"ok": True, "sheet": path}

    @app.get("/api/timings")
    def get_timings():
        return {"steps": station.timings.summary(), "health": timing.pi_health(),
                "still_frames": station.still.settings.still_frames, "camera_fps": station.camera.fps}

    @app.post("/api/timings")
    def post_timing(body: Dict[str, Any] = Body(...)):
        # The page reports what only it can see: how long a match takes to show, and its frame rate.
        step, ms = str(body.get("step", "")), body.get("ms")
        if step not in ("page_show", "page_frame") or not isinstance(ms, (int, float)) or not 0 <= ms < 60000:
            raise HTTPException(status_code=400, detail="step must be page_show or page_frame, ms a duration")
        station.timings.add(step, ms / 1000.0)
        return {"ok": True}

    @app.get("/stream.mjpg")
    async def stream():
        async def frames():
            seen = -1
            while True:
                with station.lock:
                    version, jpeg = station.preview_version, station.preview
                if jpeg is not None and version != seen:
                    seen = version
                    yield (b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
                           + str(len(jpeg)).encode() + b"\r\n\r\n" + jpeg + b"\r\n")
                await asyncio.sleep(0.05)
        return StreamingResponse(frames(), media_type="multipart/x-mixed-replace; boundary=frame")

    @app.get("/preview.jpg")
    def preview():
        from fastapi.responses import Response
        with station.lock:
            jpeg = station.preview
        if jpeg is None:
            raise HTTPException(status_code=404, detail="No frame yet.")
        return Response(jpeg, media_type="image/jpeg")

    @app.websocket("/ws")
    async def ws(socket: WebSocket):
        await socket.accept()

        async def sender():
            seen = -1
            while True:
                if station.version != seen:
                    state = station.state()
                    seen = state["version"]
                    await socket.send_json(state)
                await asyncio.sleep(0.05)

        task = asyncio.create_task(sender())
        try:
            while True:
                msg = await socket.receive_json()
                try:
                    if "action" in msg:
                        station.action(str(msg["action"]))
                except SessionError as e:
                    with station.lock:
                        station._say(str(e), "warn")
                        station._changed()
        except WebSocketDisconnect:
            pass
        finally:
            task.cancel()

    return app


def main(argv: Optional[List[str]] = None) -> int:
    from dotenv import load_dotenv
    load_dotenv()
    camera_default = os.getenv("STATION_CAMERA", "").strip() or None
    ap = argparse.ArgumentParser(description="Run the scanning station web app.")
    ap.add_argument("--camera", required=camera_default is None, default=camera_default,
                    help="files:<deck folder> (M3 adds pi); default STATION_CAMERA from .env")
    ap.add_argument("--host", default="127.0.0.1", help="address to listen on (default 127.0.0.1 only)")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--loop", action="store_true", help="play a file camera's deck again and again")
    args = ap.parse_args(argv)

    from station import db, mode
    if not os.getenv("MTG_MODE", "").strip():
        print("Not starting: set MTG_MODE explicitly (dev or live).", file=sys.stderr)
        return 1
    try:
        mode_name = mode.check_pairing(db.DB_NAME)
    except mode.ModeError as e:
        print(f"Not starting: {e}", file=sys.stderr)
        return 1
    try:
        cam = camera_mod.open_camera(args.camera)
    except (ValueError, FileNotFoundError) as e:
        print(f"Not starting: {e}", file=sys.stderr)
        return 1
    if args.loop and isinstance(cam, camera_mod.FileCamera):
        cam.loop = True
    import uvicorn
    station = Station(cam, mode_name=mode_name, use_image_cache=mode_name == mode.DEV)
    print(f"Station ({mode_name.upper()} mode, database {db.DB_NAME}): http://{args.host}:{args.port}/")
    uvicorn.run(create_app(station), host=args.host, port=args.port, log_level="warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
