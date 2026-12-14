"""Production L0 scheduling. An explicit, bounded mode is used for engineering checks."""

import asyncio
import argparse
import json
import logging
import logging.handlers
import resource
import sys
import shutil
import signal
import time
from pathlib import Path
from urllib.parse import urlsplit
from .discovery import (
    roll_core,
    periods,
    catalog,
    core_url,
    page_url,
    transitions,
    Scout,
    CLOB,
)
from .feeds import feed_specs, supervise_feed
from .universe import feeds_from_plan
from .recorder import Recorder
from .rest import capture_rest_once
from .storage import canonical
from .time_sync import observe_clock

SPOT = "https://api.binance.com/api/v3/"
FUT = "https://fapi.binance.com/fapi/v1/"
DENIED = (401, 403, 418, 429, 451)
GIB = 1024**3


def atomic(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(canonical(obj))
    tmp.replace(path)


def resources():
    r = resource.getrusage(resource.RUSAGE_SELF)
    return dict(
        cpu_s=r.ru_utime + r.ru_stime,
        peak_rss_kib=r.ru_maxrss // (1024 if sys.platform == "darwin" else 1),
        utc_ns=time.time_ns(),
    )


def log_to(directory, name):
    directory.mkdir(exist_ok=True, parents=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.handlers.RotatingFileHandler(
                directory / (name + ".log"), maxBytes=4 * 1024**2, backupCount=5
            ),
        ],
    )


class Runtime:
    def __init__(self, rec, root, cfg, stop):
        self.rec, self.root, self.cfg, self.stop = rec, root, cfg, stop
        self.members = {}
        self.selection = None
        self.scout = Scout()
        self.watch = []
        self.feeds = {}
        self.specs = {}
        self.switching = None
        self.blocked = set()
        self.fees = {}
        self.errors = []
        self.active_errors = set()
        self.refresh = set()
        self.damage = {}
        self.preview = {}
        self.reset_at = {}
        self.last_refresh = 0
        self.last_by_shard = {}
        self.failed_specs = set()

    def record(self, kind, body):
        if not self.rec.stop.is_set():
            self.rec.receive("m2_control", kind, "supervisor", canonical(body))

    def alert(self, msg):
        logging.error("%s", msg)
        self.errors = (self.errors + [msg])[-10:]
        self.active_errors.add(msg)
        self.record("alert", {"message": msg})

    def clear_alert(self, msg):
        if msg in self.active_errors:
            self.active_errors.remove(msg)
            self.record("alert_resolved", {"message": msg})

    async def pause(self, n):
        try:
            await asyncio.wait_for(self.stop.wait(), n)
        except TimeoutError:
            pass

    @staticmethod
    def _rest_endpoint_key(url):
        u = urlsplit(url)
        return f"{u.hostname}{u.path or '/'}"

    async def get(self, url):
        host = urlsplit(url).hostname
        endpoint = self._rest_endpoint_key(url)
        if self.stop.is_set() or host in self.blocked:
            return
        r = await asyncio.to_thread(
            capture_rest_once, self.rec, url, timeout=9, include_body=True
        )
        if r["status"] in DENIED:
            self.blocked.add(host)
            self.alert(f"BLOCKED {host} HTTP {r['status']}")
        if not r["ok"]:
            logging.warning("REST %s %s", host, r["status"])
            return
        try:
            parsed = json.loads(r["body"])
            self.clear_alert("invalid REST JSON " + endpoint)
            return parsed, r["observed_ns"]
        except ValueError:
            self.alert("invalid REST JSON " + endpoint)

    async def supervise(self, spec, stop):
        shard = tuple(sorted((spec[2] or {}).get("assets_ids", [])))

        def refresh(conn):
            if self.cfg.get("local_repair") and conn in self.refresh:
                if spec is self.switching:
                    return False
                now = time.monotonic()
                # Never tear down a healthy group for a single leg.
                wanted = set(spec[2]["assets_ids"])
                bad = wanted.intersection(self.damage.get(conn, ()))
                self.reset_at = {
                    k: t
                    for k, t in self.reset_at.items()
                    if now - t < (5 if self.cfg.get("repair_two_sided") else 12)
                }
                ids = {t for t in bad if t not in self.reset_at}
                if ids:
                    self.refresh.discard(conn)
                    self.reset_at.update(dict.fromkeys(ids, now))
                    self.record(
                        "targeted_repair", dict(connection=conn, tokens=sorted(ids))
                    )
                    return ids
                return False
            if (
                spec is self.switching
                or conn not in self.refresh
                or time.monotonic() - self.last_refresh < 10
                or time.monotonic() - self.last_by_shard.get(shard, -30) < 30
            ):
                return False
            self.refresh.discard(conn)
            self.last_refresh = time.monotonic()
            self.last_by_shard = {
                k: v
                for k, v in self.last_by_shard.items()
                if self.last_refresh - v < 30
            }
            self.last_by_shard[shard] = self.last_refresh
            self.record("resync_requested", dict(connection=conn))
            return True

        result = await supervise_feed(
            self.rec, *spec, stop, refresh=refresh if spec[0] == "polymarket" else None
        )
        if result["halted"]:
            self.failed_specs.add(spec[0])
            self.alert("source halted " + spec[0])
            self.record("source_halted", result)
        return result

    def launch(self, key, spec):
        if spec[0] in self.failed_specs:
            return
        flag = asyncio.Event()
        self.specs[key] = spec
        self.feeds[key] = (flag, asyncio.create_task(self.supervise(spec, flag)))

    async def retire(self, keys):
        jobs = []
        for k in list(keys):
            self.specs.pop(k, None)
            flag, task = self.feeds.pop(k)
            flag.set()
            jobs.append(task)
        if jobs:
            await asyncio.gather(*jobs)

    async def external(self, base, specs):
        while not self.stop.is_set():
            pre = await self.get(base + "time")
            if pre:
                if (
                    not isinstance(pre[0], dict)
                    or type(pre[0].get("serverTime")) is not int
                ):
                    self.alert("invalid time preflight " + urlsplit(base).hostname)
                    return
                break
            if urlsplit(base).hostname in self.blocked:
                return
            await self.pause(15)
        if self.stop.is_set():
            return
        for spec in specs:
            self.launch(spec[0], spec)
        await self.pause(1)
        while not self.stop.is_set():
            for symbol in ("BTCUSDT", "ETHUSDT"):
                await self.get(
                    base
                    + "depth?symbol="
                    + symbol
                    + "&limit="
                    + ("5000" if base == SPOT else "1000")
                )
                if urlsplit(base).hostname in self.blocked:
                    await self.retire([s[0] for s in specs if s[0] in self.feeds])
                    return
            await self.pause(10)

    async def handover(self, wanted, result):
        # Keep the same live core socket. Only subscribe to additions. The
        # supervisor uses the current union if it must reconnect mid-handoff.
        if not self.cfg.get("overlap_seconds") or not self.selection:
            return

        def core(members):
            return tuple(
                sorted(
                    t
                    for m in members.values()
                    if m["pool"] == "A"
                    for t in m["outcomes"]
                )
            )

        old, new = core(self.members), core(result["members"])
        if old == new or not old or not new:
            return
        union = sorted(set(old) | set(new))
        before = dict(old=old, new=new, plan=result["plan"]["plan_id"])
        if (
            old not in self.feeds
            or new not in wanted
            or len(union) > self.cfg["token_cap"]
        ):
            self.record(
                "rotation_gap",
                dict(before, reason="no dedicated shard or insufficient headroom"),
            )
            return
        spec = self.specs[old]
        marker = self.rec.receive(
            "m2_control", "rotation_begin", "supervisor", canonical(before)
        )
        self.switching = spec
        spec[2]["assets_ids"] = union
        deadline = time.monotonic() + min(25, self.cfg["overlap_seconds"])
        confirmed = None
        while (
            not self.stop.is_set()
            and not self.rec.stop.is_set()
            and time.monotonic() < deadline
        ):
            try:
                path = self.root / "derived" / "l1.json"
                with path.open("rb") as stream:
                    state = json.loads(stream.read(262144))
                if (
                    state["session"] == self.rec.session
                    # Processing the marker itself suffices if all target
                    # snapshots already arrived on this live connection.
                    and state["seq"] >= marker
                    and 0 <= time.time_ns() - state["utc_ns"] < 4e9
                ):
                    for conn, tokens in state["snapshots"].items():
                        if set(new) <= set(tokens):
                            confirmed = dict(connection=conn, seq=state["seq"])
                            break
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                pass
            if confirmed:
                break
            await self.pause(0.25)
        self.record(
            "rotation_decision",
            dict(before, confirmation=confirmed, server_unsubscribe_ack=None),
        )
        if not confirmed:
            self.alert("rotation gap: unconfirmed target before retiring expired IDs")
        spec[2]["assets_ids"] = list(new)
        self.switching = None
        self.feeds[new] = self.feeds.pop(old)
        self.specs[new] = self.specs.pop(old)

    async def prewarm(self, boundary):
        if self.preview or not self.members or self.stop.is_set():
            return
        old = tuple(
            sorted(
                t
                for m in self.members.values()
                if m["pool"] == "A"
                for t in m["outcomes"]
            )
        )
        if len(old) != 16 or old not in self.feeds:
            return
        response = await self.get(core_url(boundary))
        if not response or time.time() >= boundary or self.stop.is_set():
            return
        now = time.time_ns()
        candidate = catalog(
            response[0]["markets"],
            [],
            now,
            self.cfg,
            self.scout,
            target_period=boundary,
        )
        members = candidate["members"]
        if candidate["missing_core"] or len(members) != 8:
            self.record("preview_incomplete", candidate)
            return
        extra = {c: m for c, m in members.items() if c not in self.members}
        ids = {t for m in extra.values() for t in m["outcomes"]}
        if (
            not ids
            or ids.intersection(self.tokens())
            or len(ids) + len(old) > self.cfg["token_cap"]
            or len(extra) + len(self.members) > self.cfg["condition_cap"]
        ):
            return
        self.preview = extra
        self.record(
            "preview_begin",
            dict(boundary=boundary, old=old, added=sorted(ids), candidate=candidate),
        )
        for change in transitions({}, extra, now):
            self.record("membership", change)
        self.specs[old][2]["assets_ids"] = sorted(set(old) | ids)

    async def install_plan(self, result, now):
        new = result["members"]
        if self.cfg.get("local_repair"):
            core = {t for m in new.values() if m["pool"] == "A" for t in m["outcomes"]}
            if len(core) != 16 or not any(
                set(c["tokens"]) == core for c in result["plan"]["connections"]
            ):
                self.record("incomplete_plan", result)
                self.alert("core shard missing, retaining previous plan")
                return
        self.record("selection", result)
        changes = list(transitions(self.members, new, now))
        specs = feeds_from_plan(result["plan"])
        wanted = {
            tuple(sorted(s[2]["assets_ids"])): s for s in specs if s[0] == "polymarket"
        }
        for change in changes:
            if change["action"] == "join" and change["cid"] not in self.preview:
                self.record("membership", change)
        await self.handover(wanted, result)
        if self.preview and any(
            m["pool"] == "A" for c, m in new.items() if c not in self.members
        ):
            self.record(
                "preview_end",
                dict(
                    joined=sorted(self.preview.keys() & new.keys()),
                    unused=sorted(self.preview.keys() - new.keys()),
                ),
            )
            for c, m in self.preview.items():
                if c not in new:
                    self.record(
                        "membership",
                        dict(
                            action="exit", cid=c, market=m, reason="preview superseded"
                        ),
                    )
            self.preview = {}
        await self.retire(
            [k for k in self.feeds if isinstance(k, tuple) and k not in wanted]
        )
        for change in changes:
            if change["action"] == "exit":
                self.record("membership", change)
        self.members = new
        self.selection = result
        if (
            not result["missing_core"]
            and result.get("fetch_complete_within_limit") is True
            and new
            and all(m["close_ns"] > time.time_ns() for m in new.values())
        ):
            for msg in sorted(
                self.active_errors.intersection(
                    {
                        "discovery incomplete",
                        "core shard missing, retaining previous plan",
                        "incomplete discovery, no silent removal of existing group",
                        "optional catalog paging incomplete, core plan retained",
                        "rotation gap: unconfirmed target before retiring expired IDs",
                    }
                )
            ):
                self.record(
                    "alert_resolved", dict(message=msg, plan=result["plan"]["plan_id"])
                )
                self.active_errors.remove(msg)
        self.watch = result["scouts"]
        self.scout.prune(self.watch)
        # Clear scout book alerts for tokens no longer in the scout watchlist
        # (historical alerts remain preserved in self.errors and m2_control).
        watch_set = set(self.watch)
        for msg in sorted(self.active_errors):
            if msg.startswith("invalid scout book "):
                tok = msg[len("invalid scout book ") :]
                if tok not in watch_set:
                    self.clear_alert(msg)
        self.fees = {t: f for t, f in self.fees.items() if t in self.tokens()}
        for k, spec in wanted.items():
            if k not in self.feeds and not self.stop.is_set():
                self.launch(k, spec)
        if result["missing_core"]:
            self.alert("missing core " + str(result["missing_core"]))

    def discovery_delay(self, query, now):
        # One bounded refresh at a crossed boundary, even after slow paging.
        gap = self.cfg["discovery_seconds"]
        if not self.cfg.get("separate_core"):
            return gap
        return max(1, min(gap, (query // 300 + 1) * 300 + 1 - now))

    async def discover(self):
        while not self.stop.is_set():
            query = int(time.time())
            query_periods = periods(query)
            core = await self.get(core_url(query))
            # A core query can straddle the exact settlement boundary. Refresh
            # once with current slugs before waiting on unrelated catalog pages.
            if core and self.cfg.get("separate_core") and not self.stop.is_set():
                now = time.time_ns()
                first = catalog(core[0]["markets"], [], now, self.cfg, self.scout)
                if first["missing_core"] and query_periods != periods(now // 10**9):
                    self.record("incomplete_plan", first)
                    core = await self.get(core_url(now // 10**9))
                    now = time.time_ns()
                    first = (
                        catalog(core[0]["markets"], [], now, self.cfg, self.scout)
                        if core
                        else None
                    )
                if first and not first["missing_core"]:
                    for msg in (
                        "discovery incomplete",
                        "incomplete discovery, no silent removal of existing group",
                        "core shard missing, retaining previous plan",
                    ):
                        self.clear_alert(msg)
                early = (
                    roll_core(self.selection, first, self.cfg, now) if first else None
                )
                if early and not self.stop.is_set():
                    await self.install_plan(early, now)
            boundary = (query // 300 + 1) * 300
            if 0 < boundary - time.time() <= self.cfg.get("preview_seconds", 0):
                await self.prewarm(boundary)
            if (
                self.cfg.get("overlap_seconds")
                and self.members
                and 0 <= (query // 300 + 1) * 300 - time.time() < 12
            ):
                self.record(
                    "paging_deferred",
                    dict(
                        reason="core boundary", retained_conditions=list(self.members)
                    ),
                )
                await self.pause(self.discovery_delay(query, time.time()))
                continue
            events = []
            cursor = None
            ok = bool(core)
            if core:
                for _ in range(self.cfg["pages"]):
                    if self.stop.is_set():
                        return
                    page = await self.get(page_url(self.cfg["page_size"], cursor))
                    if not page:
                        ok = False
                        break
                    events += page[0]["events"]
                    cursor = page[0].get("next_cursor")
                    if not cursor:
                        break
            if self.stop.is_set():
                return
            now = time.time_ns()
            if core:
                result = catalog(core[0]["markets"], events, now, self.cfg, self.scout)
                result.update(more_pages=bool(cursor), fetch_complete_within_limit=ok)
                if (self.members or self.cfg.get("separate_core")) and (
                    not ok or result["missing_core"]
                ):
                    self.record("incomplete_plan", result)
                    if result["missing_core"]:
                        self.alert(
                            "incomplete discovery, no silent removal of existing group"
                        )
                    else:
                        for msg in (
                            "discovery incomplete",
                            "incomplete discovery, no silent removal of existing group",
                            "core shard missing, retaining previous plan",
                        ):
                            self.clear_alert(msg)
                        self.alert(
                            "optional catalog paging incomplete, core plan retained"
                        )
                    await self.pause(self.discovery_delay(query, time.time()))
                    continue
                await self.install_plan(result, now)
            if not ok:
                self.record(
                    "discovery_gap",
                    dict(
                        core_received=bool(core),
                        events_observed=len(events),
                        retained_conditions=list(self.members),
                        expected_core=periods(now // 10**9),
                    ),
                )
                self.alert("discovery incomplete")
            delay = (
                min(2, self.cfg["discovery_seconds"])
                if not core and not self.members
                else self.discovery_delay(query, time.time())
            )
            await self.pause(delay)

    def tokens(self):
        return list(
            dict.fromkeys(
                self.watch + [t for m in self.members.values() for t in m["outcomes"]]
            )
        )

    def probe_order(self, tokens, due, turn, now):
        # Three scheduled checks on subscribed markets, then one scout. Inside
        # each lane serve the least recently scheduled token first.
        live = {t for m in self.members.values() for t in m["outcomes"]}
        ready = [t for t in tokens if due[t] <= now]
        if not ready:
            return None
        return min(ready, key=lambda t: ((t in live) != (turn % 4 != 3), due[t]))

    async def books(self):
        due = {}
        turn = 0
        while not self.stop.is_set():
            tokens = self.tokens()
            due = {t: due.get(t, 0) for t in tokens}
            if not tokens or "clob.polymarket.com" in self.blocked:
                await self.pause(1)
                continue
            token = self.probe_order(tokens, due, turn, time.monotonic())
            if token is None:
                await self.pause(0.2)
                continue
            if self.fees.get(token, (0,))[0] <= time.monotonic():
                fee = await self.get(CLOB + "fee-rate?token_id=" + token)
                if fee:
                    self.fees[token] = (time.monotonic() + 300, fee[0].get("base_fee"))
            if (
                self.stop.is_set()
                or token not in self.tokens()
                or "clob.polymarket.com" in self.blocked
            ):
                continue
            lane = next(
                (m["pool"] for m in self.members.values() if token in m["outcomes"]),
                "scout",
            )
            self.record("book_probe", dict(token=token, lane=lane, turn=turn))
            turn += 1
            row = await self.get(CLOB + "book?token_id=" + token)
            if row and token in self.watch:
                try:
                    self.scout.add(token, *row, self.fees.get(token, (None, None))[1])
                    self.clear_alert("invalid scout book " + token)
                except (KeyError, TypeError, ValueError, ArithmeticError):
                    self.alert("invalid scout book " + token)
            due[token] = time.monotonic() + (2 if token in self.watch else 6)
            await self.pause(0.12)

    async def clocks(self):
        while not self.stop.is_set():
            self.record("clock_observation", await asyncio.to_thread(observe_clock))
            await self.pause(60)

    def health(self, phase):
        free = shutil.disk_usage(self.root).free
        if phase == "running":
            self.refresh.clear()
            # Read optional bounded hints, never wait for downstream acknowledgement.
            try:
                with (self.root / "derived/l1.json").open("rb") as f:
                    tail = json.loads(f.read(262144))
                if (
                    tail["session"] == self.rec.session
                    and 0 <= time.time_ns() - tail["utc_ns"] < 5e9
                ):
                    ids = tail["resync"]
                    if isinstance(ids, list) and all(
                        isinstance(i, str) and len(i) == 32 for i in ids
                    ):
                        self.refresh = set(ids)
                        self.damage = tail.get("damaged", {})
                        if (
                            self.cfg.get("local_repair")
                            and tail.get("backlog", {}).get("queued", 0) > 0
                        ):
                            self.refresh.clear()
            except (OSError, KeyError, TypeError, ValueError, AttributeError):
                self.refresh.clear()
            if free < self.cfg["reserve_bytes"] + 128 * 1024**2:
                self.rec.fail("disk safety reserve")
            if (
                self.rec.q.qsize() >= 0.8 * self.rec.q.maxsize
                or self.rec.pending_bytes >= 0.8 * self.rec.q_limit
            ):
                self.alert("queue >=80%")
            else:
                self.clear_alert("queue >=80%")
        if phase == "stopping" and free < self.cfg["reserve_bytes"] + 128 * 1024**2:
            self.rec.fail("disk safety reserve")
        now_ns = time.time_ns()
        expired_markets = [
            dict(cid=cid, close_ns=m["close_ns"])
            for cid, m in sorted(self.members.items())
            if m["close_ns"] <= now_ns
        ]
        result = dict(
            resources(),
            phase=phase,
            stopping_since_ns=getattr(self, "stopping_since_ns", None),
            stats=dict(self.rec.stats),
            capacity=self.rec.q.maxsize,
            byte_capacity=self.rec.q_limit,
            queued=self.rec.q.qsize(),
            queued_bytes=self.rec.pending_bytes,
            free=free,
            alerts=sorted(self.active_errors),
            recent_alerts=self.errors,
            blocked=sorted(self.blocked),
            selected=len(self.members),
            expired=len(expired_markets),
            expired_markets=expired_markets,
            planned_tokens=sum(len(m["outcomes"]) for m in self.members.values()),
            failure=self.rec.failure,
            session=self.rec.session,
            settlement="BLOCKED",
        )
        atomic(self.root / "l0.json", result)
        return result

    async def run(self):
        self.last_refresh = time.monotonic() - 25
        self.record("settings", self.cfg)
        tasks = [
            asyncio.create_task(job())
            for job in (
                (self.discover, self.clocks, self.books)
                if self.cfg.get("polymarket", True)
                else (self.clocks,)
            )
        ]
        if self.cfg["binance"]:
            specs = feed_specs()
            tasks.extend(
                [
                    asyncio.create_task(self.external(SPOT, specs[:1])),
                    asyncio.create_task(self.external(FUT, specs[1:])),
                ]
            )
        try:
            while not self.stop.is_set() and not self.rec.stop.is_set():
                for task in tasks + [t for f, t in self.feeds.values()]:
                    if task.done():
                        task.result()
                self.health("running")
                await self.pause(1)
        except Exception as error:
            self.rec.fail("supervisor: " + str(error))
            raise
        finally:
            self.stop.set()
            # Stop accepting new WS work before waiting for outstanding REST.
            # Keep watchdog visibility without pretending that recording continues.
            self.stopping_since_ns = time.time_ns()
            for flag, _ in self.feeds.values():
                flag.set()

            async def finish():
                results = await asyncio.gather(*tasks, return_exceptions=True)
                await self.retire(list(self.feeds))
                return results

            drain = asyncio.create_task(finish())
            while not drain.done():
                self.health("stopping")
                await asyncio.wait({drain}, timeout=1)
            results = await drain
            for cid, m in {**self.members, **self.preview}.items():
                self.record(
                    "membership",
                    dict(action="exit", cid=cid, market=m, reason="session ended"),
                )
            for result in results:
                if isinstance(result, Exception):
                    self.rec.fail(str(result))


async def run(root, cfg, seconds):
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for s in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(s, stop.set)
    if seconds:
        loop.call_later(seconds, stop.set)
    start = time.monotonic()
    with Recorder(
        root / "raw",
        **{
            k: cfg[k]
            for k in (
                "codec",
                "reserve_bytes",
                "queue_records",
                "queue_bytes",
                "batch_records",
                "batch_seconds",
                "max_payload",
            )
        },
    ) as rec:
        rt = Runtime(rec, root, cfg, stop)
        await rt.run()
    print(
        json.dumps(
            dict(rt.health("stopped"), duration_s=time.monotonic() - start), indent=2
        )
    )
    if rec.failure:
        raise SystemExit(1)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("root", type=Path)
    p.add_argument("--config", type=Path, default=Path("config/production.json"))
    life = p.add_mutually_exclusive_group(required=True)
    life.add_argument("--seconds", type=int)
    life.add_argument("--service", action="store_true")
    args = p.parse_args()
    cfg = json.loads(args.config.read_text())
    root = args.root
    if args.seconds is not None and (not 1 <= args.seconds <= 870 or root.exists()):
        p.error("use a new directory and 1..870 seconds")
    if root.exists() and not (root / ".m2-only").is_file():
        p.error("not an isolated M2 directory")
    if (
        cfg["codec"] not in ("zstd1", "zstd3")
        or cfg["reserve_bytes"] < 30_000_000_000
        or not 1 <= cfg["pages"] <= 10
        or not 1 <= cfg["page_size"] <= 20
        or cfg["discovery_seconds"] < 10
    ):
        p.error("unsafe config")
    root.mkdir(exist_ok=True, parents=True)
    (root / ".m2-only").touch()
    if shutil.disk_usage(root).free < cfg["reserve_bytes"] + 128 * 1024**2:
        p.error("insufficient disk space")
    log_to(root, "l0")
    asyncio.run(run(root, cfg, args.seconds))


if __name__ == "__main__":
    main()
