import math
import os
import sqlite3
import time
from collections import Counter

from .transports.wire import dump, loads


class Store:
    def __init__(self, path):
        if path != ":memory:":
            os.close(os.open(path, os.O_CREAT | os.O_RDWR, 0o600))
        self.db = sqlite3.connect(path, timeout=1)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT, started REAL, route TEXT, body TEXT,
            status INTEGER, result TEXT, decisions TEXT, selected TEXT, outcome TEXT
        );
        CREATE TABLE IF NOT EXISTS attempts (
            id INTEGER PRIMARY KEY, request_id INTEGER REFERENCES requests(id) ON DELETE CASCADE,
            connection TEXT, model TEXT, credential_id TEXT, started REAL, elapsed REAL, outcome TEXT,
            charged INTEGER DEFAULT 0, status INTEGER, sent TEXT, raw TEXT, projected TEXT, detail TEXT,
            charged_at REAL
        );
        CREATE INDEX IF NOT EXISTS attempt_scope ON attempts(connection, model, started);
        CREATE TABLE IF NOT EXISTS quota_usage (
            credential_id TEXT, model TEXT, window_start INTEGER, expires REAL, used INTEGER,
            PRIMARY KEY(credential_id, model, window_start));
        CREATE INDEX IF NOT EXISTS quota_expiry ON quota_usage(expires);
        CREATE TABLE IF NOT EXISTS rolling_usage (
            id INTEGER PRIMARY KEY AUTOINCREMENT, attempt_id INTEGER NOT NULL,
            credential_id TEXT NOT NULL, model TEXT NOT NULL, charged_at REAL NOT NULL, expires REAL NOT NULL
        );
        CREATE INDEX IF NOT EXISTS rolling_scope ON rolling_usage(credential_id, model, charged_at);
        CREATE INDEX IF NOT EXISTS rolling_expiry ON rolling_usage(expires);
        CREATE INDEX IF NOT EXISTS attempt_charge ON attempts(credential_id, charged_at);
        CREATE INDEX IF NOT EXISTS attempt_request ON attempts(request_id);
        CREATE TABLE IF NOT EXISTS disabled (connection TEXT, model TEXT, PRIMARY KEY(connection,model));
        CREATE TABLE IF NOT EXISTS provider_availability (
            credential_id TEXT NOT NULL, bucket TEXT NOT NULL, used_percent REAL NOT NULL,
            window_s REAL, reset REAL, observed REAL NOT NULL, PRIMARY KEY(credential_id,bucket));
        CREATE INDEX IF NOT EXISTS provider_availability_expiry ON provider_availability(reset);
        CREATE TABLE IF NOT EXISTS provider_availability_seen (
            credential_id TEXT PRIMARY KEY, observed REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS provider_health (
            credential_id TEXT PRIMARY KEY, status TEXT NOT NULL, observed REAL NOT NULL,
            blocked_until REAL);
        CREATE TABLE IF NOT EXISTS caps (credential_id TEXT, model TEXT, source TEXT, remaining INTEGER,
            reset REAL, observed REAL, bucket_id TEXT NOT NULL DEFAULT '',
            PRIMARY KEY(credential_id,model,source,bucket_id));
        UPDATE requests SET status=503, outcome='interrupted' WHERE outcome IS NULL;
        UPDATE attempts SET outcome='interrupted' WHERE outcome IS NULL;
        """)

    def request(self, route, body):
        with self.db:
            return self.db.execute("INSERT INTO requests(started,route,body) VALUES(?,?,?)",
                                   (time.time(), route, dump(body))).lastrowid

    def finish(self, rid, status, result, decisions, selected, outcome):
        with self.db:
            self.db.execute("UPDATE requests SET status=?, result=?, decisions=?, selected=?, outcome=? WHERE id=?",
                            (status, dump(result), dump(decisions), dump(selected), outcome, rid))

    def evict(self, retain, protect_charges_since=None):
        with self.db:
            self.db.execute("DELETE FROM quota_usage WHERE expires<=?", (time.time(),))
            self.db.execute("DELETE FROM rolling_usage WHERE expires<=?", (time.time(),))
            self.db.execute("""DELETE FROM requests WHERE id IN (SELECT id FROM requests WHERE outcome IS NOT NULL
                            AND outcome != 'unauthorized'
                            ORDER BY id DESC LIMIT -1 OFFSET ?) AND NOT EXISTS (
                            SELECT 1 FROM attempts WHERE request_id=requests.id AND charged_at>=?)""",
                            (retain, protect_charges_since))
            self.db.execute("""DELETE FROM requests WHERE id IN (SELECT id FROM requests WHERE outcome='unauthorized'
                            ORDER BY id DESC LIMIT -1 OFFSET ?)""", (min(retain, 100),))

    def attempt(self, rid, target, credential_id):
        with self.db:
            return self.db.execute("INSERT INTO attempts(request_id,connection,model,credential_id,started)"
                                   " VALUES(?,?,?,?,?)", (rid, *target.pair, credential_id, time.time())).lastrowid

    def extend_rolling(self, limits):
        with self.db:
            self.db.executemany("""UPDATE rolling_usage SET expires=max(expires, charged_at + ?)
                                   WHERE credential_id=? AND model=?""",
                                ((window, credential_id, model)
                                 for (credential_id, model), window in limits.items()))

    def rolling_used(self, credential_id, model, start):
        return self.db.execute("""SELECT count(*), min(charged_at) FROM rolling_usage
                                  WHERE credential_id=? AND model=? AND charged_at>?""",
                               (credential_id, model, start)).fetchone()

    def submitted(self, aid, sent, credential_id, model, charged_at, windows, rolling_charges=()):
        with self.db:
            self.db.execute("UPDATE attempts SET sent=?, charged=1, charged_at=? WHERE id=?",
                            (dump(sent), charged_at, aid))
            for scope, start, end in windows:
                self.db.execute("""INSERT INTO quota_usage VALUES(?,?,?,?,1)
                    ON CONFLICT(credential_id,model,window_start) DO UPDATE SET
                    used=used+1, expires=max(expires,excluded.expires)""",
                    (credential_id, scope, start, float(end)))
            if credential_id is not None:
                self.db.executemany("""INSERT INTO rolling_usage(attempt_id,credential_id,model,charged_at,expires)
                                       VALUES(?,?,?,?,?)""",
                                    ((aid, credential_id, scope, charged_at, expires)
                                     for scope, expires in rolling_charges))
                self.db.execute("UPDATE caps SET remaining=max(0, remaining-1) WHERE credential_id=? AND model IN ('',?)"
                                " AND (reset IS NULL OR reset>?)", (credential_id, model, charged_at))

    def discard_attempt(self, aid):
        with self.db:
            self.db.execute("DELETE FROM attempts WHERE id=?", (aid,))


    def finished_attempt(self, aid, elapsed, outcome, status, raw, projected, detail, *, sent=None):
        with self.db:
            self.db.execute("UPDATE attempts SET elapsed=?,outcome=?,status=?,raw=?,projected=?,detail=?,"
                            "sent=coalesce(?,sent) WHERE id=?",
                            (elapsed, outcome, status, dump(raw), dump(projected), detail,
                             dump(sent) if sent is not None else None, aid))

    def used(self, credential_id, model, start):
        row = self.db.execute("SELECT used FROM quota_usage WHERE credential_id=? AND model=? AND window_start=?",
                              (credential_id, model, start)).fetchone()
        return row[0] if row else 0

    def charged_since(self, credential_id, model, since):
        return self.db.execute("SELECT count(*) FROM attempts WHERE charged_at>=? AND credential_id=?"
                               " AND (?='' OR model=?)", (since, credential_id, model, model)).fetchone()[0]

    def stats(self, connection, model):
        return self.db.execute("SELECT avg(elapsed), avg(outcome IN ('success','incomplete')), count(*) FROM attempts"
                               " WHERE connection=? AND model=? AND outcome IN ('success','incomplete','failure','timeout')",
                               (connection, model)).fetchone()

    def disabled(self):
        return {tuple(r) for r in self.db.execute("SELECT connection,model FROM disabled")}

    def toggle(self, connection, model, state):
        with self.db:
            sql = "INSERT OR IGNORE INTO disabled VALUES(?,?)" if state else "DELETE FROM disabled WHERE connection=? AND model=?"
            self.db.execute(sql, (connection, model))

    def caps(self, credential_id, model, now):
        return [dict(r) for r in self.db.execute("SELECT source,bucket_id,remaining,reset,observed FROM caps"
                                                " WHERE credential_id=? AND model=? AND (reset IS NULL OR reset>?)",
                                                (credential_id, model, now))]

    def cap(self, credential_id, model, source, remaining, reset, observed):
        self.update_caps(credential_id, source, {(model, ""): (remaining, reset)}, observed)

    def update_caps(self, credential_id, source, updates, observed):
        with self.db:
            self.db.executemany("""INSERT INTO caps VALUES(?,?,?,?,?,?,?) ON CONFLICT(credential_id,model,source,bucket_id)
                DO UPDATE SET remaining=excluded.remaining, reset=excluded.reset, observed=excluded.observed
                WHERE excluded.observed>=caps.observed""", [(credential_id, model, source, remaining, reset, observed, bucket)
                    for (model, bucket), (remaining, reset) in updates.items()])
            self.db.execute("DELETE FROM caps WHERE credential_id=? AND source=? AND reset<=?",
                            (credential_id, source, observed))

    def availability(self, credential_id, now):
        return [dict(r) for r in self.db.execute(
            """SELECT bucket,used_percent,window_s,reset,observed FROM provider_availability
               WHERE credential_id=? AND (reset IS NULL OR reset>?) ORDER BY reset,bucket""",
            (credential_id, now))]

    def health(self, credential_id):
        row = self.db.execute("SELECT status,observed,blocked_until FROM provider_health WHERE credential_id=?",
                              (credential_id,)).fetchone()
        return dict(row) if row is not None else None

    def provider_blocked(self, credential_id, now):
        row = self.db.execute("SELECT status,blocked_until FROM provider_health WHERE credential_id=?",
                              (credential_id,)).fetchone()
        return row is not None and (row["status"] != "authenticated"
                                    or (row["blocked_until"] is not None and row["blocked_until"] > now))

    def observe_availability(self, credential_id, rows, observed):
        """Replace one account's display-only observations; expired windows disappear naturally."""
        clean = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            bucket = row.get("bucket")
            used = row.get("used_percent")
            window = row.get("window_s")
            reset = row.get("reset")
            if (not isinstance(bucket, str) or not 1 <= len(bucket) <= 128 or not bucket.isprintable()
                    or type(used) not in (int, float) or not 0 <= used <= 100
                    or (window is not None and (type(window) not in (int, float) or window <= 0))
                    or (reset is not None and (type(reset) not in (int, float) or reset <= observed))):
                continue
            clean.append((credential_id, bucket, float(used), float(window) if window is not None else None,
                          float(reset) if reset is not None else None, observed))
        with self.db:
            # Usage, headers and SSE are independent partial snapshots. Never erase
            # unrelated windows, and never let an older snapshot overwrite a newer one.
            latest = self.db.execute("SELECT observed FROM provider_availability_seen WHERE credential_id=?",
                                     (credential_id,)).fetchone()
            if latest is not None and observed < latest["observed"]:
                return
            self.db.executemany("""INSERT INTO provider_availability VALUES(?,?,?,?,?,?)
                ON CONFLICT(credential_id,bucket) DO UPDATE SET used_percent=excluded.used_percent,
                window_s=excluded.window_s,reset=excluded.reset,observed=excluded.observed""", clean)
            self.db.execute("DELETE FROM provider_availability WHERE reset<=?", (observed,))
            self.db.execute("""INSERT INTO provider_availability_seen VALUES(?,?)
                ON CONFLICT(credential_id) DO UPDATE SET observed=excluded.observed""",
                            (credential_id, observed))

    def observe_health(self, credential_id, status, observed, blocked_until=None):
        if status not in {"authenticated", "invalid"}:
            return
        if blocked_until is not None and (type(blocked_until) not in (int, float) or blocked_until <= observed):
            blocked_until = None
        current = self.db.execute("SELECT observed,blocked_until FROM provider_health WHERE credential_id=?",
                                  (credential_id,)).fetchone()
        if current is not None and observed < current["observed"]:
            return
        # Health and exhaustion are independent signals. An omitted exhaustion
        # signal must not clear a still-valid transport deadline.
        if blocked_until is None and current is not None:
            blocked_until = current["blocked_until"]
        with self.db:
            self.db.execute("""INSERT INTO provider_health(credential_id,status,observed,blocked_until)
                VALUES(?,?,?,?) ON CONFLICT(credential_id) DO UPDATE SET status=excluded.status,
                observed=excluded.observed,blocked_until=excluded.blocked_until""",
                            (credential_id, status, observed, blocked_until))

    def recover_provider(self, credential_id, observed):
        """Authentication recovery explicitly clears health and exhaustion state."""
        with self.db:
            self.db.execute("""INSERT INTO provider_health(credential_id,status,observed,blocked_until)
                VALUES(?,'authenticated',?,NULL) ON CONFLICT(credential_id) DO UPDATE SET
                status='authenticated',observed=excluded.observed,blocked_until=NULL""",
                            (credential_id, observed))

    def observe_blocked(self, credential_id, blocked_until, observed):
        """Record transport-defined exhaustion separately from window percentages."""
        row = self.db.execute("SELECT status,observed FROM provider_health WHERE credential_id=?",
                              (credential_id,)).fetchone()
        if row is not None and observed < row["observed"]:
            return
        self.observe_health(credential_id, row["status"] if row is not None else "authenticated",
                            observed, blocked_until)

    def forget_availability(self, credential_id):
        with self.db:
            self.db.execute("DELETE FROM provider_availability WHERE credential_id=?", (credential_id,))
            self.db.execute("DELETE FROM provider_availability_seen WHERE credential_id=?", (credential_id,))
            self.db.execute("DELETE FROM provider_health WHERE credential_id=?", (credential_id,))

    def list_requests(self, failed=False, before=None):
        return [dict(r) for r in self.db.execute("SELECT id,started,route,status,outcome,selected,"
                " (SELECT sum(elapsed) FROM attempts WHERE request_id=requests.id) AS elapsed FROM requests"
                " WHERE id <= ? AND (?=0 OR outcome NOT IN ('success','incomplete')) ORDER BY id DESC LIMIT 101",
                (before - 1 if before is not None else 2**63 - 1, failed))]

    def inspect(self, rid):
        row = self.db.execute("SELECT * FROM requests WHERE id=?", (rid,)).fetchone()
        if row is None:
            return None
        def decode(row, keys):
            return {k: loads(v) if k in keys and v is not None else v for k, v in dict(row).items()}
        return {"request": decode(row, {"body", "result", "decisions", "selected"}),
                "attempts": [decode(r, {"sent", "raw", "projected"}) for r in self.db.execute(
                    "SELECT * FROM attempts WHERE request_id=? ORDER BY id", (rid,))]}


class Routing:
    def __init__(self, store):
        self.store = store
        self.busy = Counter()
        self.pending = Counter()
        self.credential_pending = Counter()
        self.rolling_pending = Counter()
        self.credential_throttle = {}
        self.last_attempted = {}
        self.throttle = {}
        self.catalogs = {}

    @staticmethod
    def window_start(quota, now):
        return int(now) - (int(now) - quota.anchor_epoch) % quota.window_s

    def quota(self, credential_id, model, quota, now):
        key = credential_id, model
        start = self.window_start(quota, now)
        used = self.store.used(*key, start)
        pending = self.credential_pending[key]
        caps = self.store.caps(*key, now)
        available = max(0, min([quota.requests - used, *(cap["remaining"] for cap in caps)]) - pending)
        return {"unit": "requests", "limit": quota.requests, "used": used, "pending": pending,
                "available": available, "window_start": start, "reset": start + quota.window_s,
                "source": "local", "provider_caps": caps}

    def rolling(self, credential_id, model, limit, now):
        start = now - limit.window_s
        used, oldest = self.store.rolling_used(credential_id, model, start)
        pending = self.rolling_pending[credential_id, model]
        return {"unit": "requests", "limit": limit.requests, "used": used, "pending": pending,
                "available": max(0, limit.requests - used - pending), "window_start": start,
                "window_s": limit.window_s, "next_release": oldest + limit.window_s if oldest is not None else None,
                "source": "local_rolling"}

    def credential_options(self, config, pair, now, excluded=()):
        name, model = pair
        for account in config.pool(name):
            if account.id in excluded:
                continue
            until = self.credential_throttle.get(account.id, (0, 0))[1]
            quotas = [self.quota(account.id, scope, quota, now)
                      for scope, quota in (("", account.quota), (model, account.model_quotas.get(model)))
                      if quota is not None]
            quotas += [self.rolling(account.id, scope, limit, now)
                       for scope, limits in (("", account.rolling_limits),
                                             (model, account.model_rolling_limits.get(model, [])))
                       for limit in limits]
            provider = self.store.db.execute(
                "SELECT status,blocked_until FROM provider_health WHERE credential_id=?", (account.id,)).fetchone()
            provider_until = provider["blocked_until"] if provider is not None else None
            if provider is not None and provider["status"] != "authenticated":
                yield account, until, "provider_invalid"
                continue
            if provider_until is not None and provider_until > now:
                yield account, provider_until, "provider_blocked"
                continue
            blocked = [q for q in quotas if not q["available"]]
            hard = any(q["used"] >= q["limit"] or any(not cap["remaining"] for cap in q.get("provider_caps", ()))
                       for q in blocked)
            yield account, until, "quota" if hard else "quota_reserved" if blocked else None

    def credential_skip(self, config, pair, now):
        if config.spec.connections[pair[0]].auth == "none":
            return [], 0
        options = list(self.credential_options(config, pair, now))
        if not options:
            return ["no_credentials"], 0
        unlocked = [reason for _, until, reason in options if until <= now]
        if None in unlocked:
            return [], 0
        if any(reason == "provider_invalid" for _, _, reason in options):
            return ["provider_invalid"], 0
        blocked_until = [until for _, until, reason in options if reason == "provider_blocked"]
        if blocked_until:
            return ["provider_blocked"], min(blocked_until)
        if "quota_reserved" in unlocked:
            return ["quota_reserved"], 0
        usable = [until for _, until, reason in options if reason != "quota"]
        if usable:
            return ["throttled"], min(usable)
        return ["quota"], 0

    def retry_at(self, config, pair):
        return max(self.cooldown_until(pair), self.credential_skip(config, pair, time.time())[1])

    def candidates(self, config, route, remaining, exhausted, catalogs):
        disabled = self.store.disabled()
        now = time.time()
        rows = []
        for priority, t in enumerate(route.targets, 1):
            c, m = t.pair
            conn = config.spec.connections[c]
            model = conn.models[m]
            reasons = []
            if t.pair in exhausted:
                reasons.append("attempts_exhausted")
            if route.target_timeout_s > remaining:
                reasons.append("budget")
            if (c, "") in disabled or (c, m) in disabled:
                reasons.append("disabled")
            if c in catalogs and m not in catalogs[c]:
                reasons.append("not_in_catalog")
            if self.cooldown_until(t.pair) > now:
                reasons.append("throttled")
            reasons.extend(reason for reason in self.credential_skip(config, t.pair, now)[0] if reason not in reasons)
            if self.busy[c, ""] >= conn.concurrency or self.busy[c, m] >= model.concurrency:
                reasons.append("capacity")
            avg, success, samples = self.store.stats(c, m) if route.strategy == "auto" else (None, None, 0)
            metrics = {"cost": model.price_per_million, "latency": avg, "success": success}
            rows.append({"connection": c, "model": m, "priority": priority, "skip": reasons,
                         "score": None, "metrics": metrics, "samples": samples})
        if route.strategy == "auto":
            # Rank only among otherwise admissible targets, including those temporarily capacity-bound.
            ranked = [r for r in rows if set(r["skip"]) <= {"capacity", "quota_reserved"}]
            for r in ranked:
                terms = {}
                for metric, weight in route.weights.model_dump().items():
                    if not weight:
                        continue
                    val = r["metrics"][metric]
                    peers = [p["metrics"][metric] for p in ranked if p["metrics"][metric] is not None]
                    if val is None:
                        if metric in ("latency", "success"):
                            terms[metric] = (weight, 0.5)
                        continue
                    if metric in ("latency", "cost"):
                        lo, hi = min(peers), max(peers)
                        val = (hi - val) / (hi - lo) if hi > lo else 0.5
                    terms[metric] = weight, val
                denom = sum(w for w, v in terms.values())
                r["score"] = sum(w*v for w, v in terms.values()) / denom if denom else 0.5
                r["components"] = {k: v for k, (w, v) in terms.items()}
        return rows

    def cooldown_until(self, pair):
        return max(self.throttle.get(scope, (0, 0))[1] for scope in ((pair[0], ""), pair))

    def failure(self, scope, spec, delay=None, *, credential=False):
        locks = self.credential_throttle if credential else self.throttle
        n, until = locks.get(scope, (0, 0))
        cap = spec.max_cooldown_s
        base = spec.cooldown_s
        backoff = cap if n >= math.log2(cap) - math.log2(base) else math.ldexp(base, n)
        if delay is None:
            delay = backoff
        elif not credential:
            delay = max(backoff, delay)
        locks[scope] = n + 1, max(until, time.time() + min(cap, delay))
