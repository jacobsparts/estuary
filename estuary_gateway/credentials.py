import hashlib
import json
import re
import secrets
import time

from .config import Credential, Quota, RollingLimit


def digest(value):
    return hashlib.sha256(value.encode()).digest()


def password_hash(password, salt):
    return hashlib.scrypt(password.encode(), salt=salt, n=2**17, r=8, p=1, maxmem=256 * 1024**2)


class Credentials:
    def __init__(self, db):
        self.db = db
        db.executescript("""
            CREATE TABLE IF NOT EXISTS operator (id INTEGER PRIMARY KEY CHECK (id = 1),
                username TEXT NOT NULL, salt BLOB NOT NULL, password BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS operator_sessions (token_hash BLOB NOT NULL UNIQUE,
                expires_at REAL NOT NULL, operator_id INTEGER NOT NULL DEFAULT 1 CHECK (operator_id = 1),
                FOREIGN KEY (operator_id) REFERENCES operator(id) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS client_credentials (id TEXT PRIMARY KEY,
                label TEXT NOT NULL, token_hash BLOB NOT NULL UNIQUE, revoked INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS upstream_credentials (id TEXT PRIMARY KEY,
                connection TEXT NOT NULL, label TEXT NOT NULL, secret TEXT NOT NULL, proxy TEXT,
                position INTEGER NOT NULL, quota TEXT, model_quotas TEXT NOT NULL,
                rolling_limits TEXT NOT NULL, model_rolling_limits TEXT NOT NULL,
                UNIQUE(connection, position));
            CREATE TABLE IF NOT EXISTS managed_accounts (id TEXT PRIMARY KEY,
                connection TEXT NOT NULL, label TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 0,
                proxy TEXT, position INTEGER NOT NULL, quota TEXT, model_quotas TEXT NOT NULL,
                rolling_limits TEXT NOT NULL, model_rolling_limits TEXT NOT NULL,
                UNIQUE(connection, position));
        """)
    def operator(self):
        return self.db.execute("SELECT username, salt, password FROM operator WHERE id=1").fetchone()

    def enroll(self, username, salt, password):
        with self.db:
            return self.db.execute("INSERT OR IGNORE INTO operator VALUES (1, ?, ?, ?)",
                                   (username, salt, password)).rowcount == 1

    def valid_client(self, token_hash):
        return self.db.execute("SELECT 1 FROM client_credentials WHERE token_hash=? AND revoked=0",
                               (token_hash,)).fetchone() is not None

    def create_client(self, label):
        key_id, token = secrets.token_hex(8), "estuary_" + secrets.token_urlsafe(32)
        with self.db:
            self.db.execute("INSERT INTO client_credentials (id,label,token_hash) VALUES (?,?,?)",
                            (key_id, label, digest(token)))
        return key_id, token

    def revoke(self, key_id):
        with self.db:
            return self.db.execute("UPDATE client_credentials SET revoked=1 WHERE id=?", (key_id,)).rowcount == 1

    def rename_client(self, key_id, label):
        with self.db:
            return self.db.execute("UPDATE client_credentials SET label=? WHERE id=?", (label, key_id)).rowcount == 1

    def client_inventory(self):
        return [dict(r) for r in self.db.execute("SELECT id,label,revoked FROM client_credentials ORDER BY rowid")]

    def upstream(self, kind=None):
        pools = {}
        if kind in (None, "api_key"):
            for row in self.db.execute("SELECT * FROM upstream_credentials ORDER BY connection,position"):
                pools.setdefault(row["connection"], []).append(Credential(
                    row["id"], row["label"], row["secret"], row["proxy"],
                    Quota.model_validate_json(row["quota"]) if row["quota"] is not None else None,
                    {model: Quota.model_validate(quota) for model, quota in json.loads(row["model_quotas"]).items()},
                    [RollingLimit.model_validate(limit) for limit in json.loads(row["rolling_limits"])],
                    {model: [RollingLimit.model_validate(limit) for limit in limits]
                     for model, limits in json.loads(row["model_rolling_limits"]).items()}))
        if kind in (None, "managed"):
            for row in self.db.execute("SELECT * FROM managed_accounts ORDER BY connection,position"):
                pools.setdefault(row["connection"], []).append(Credential(
                    row["id"], row["label"], "", row["proxy"],
                    Quota.model_validate_json(row["quota"]) if row["quota"] is not None else None,
                    {model: Quota.model_validate(quota) for model, quota in json.loads(row["model_quotas"]).items()},
                    [RollingLimit.model_validate(limit) for limit in json.loads(row["rolling_limits"])],
                    {model: [RollingLimit.model_validate(limit) for limit in limits]
                     for model, limits in json.loads(row["model_rolling_limits"]).items()},
                    bool(row["enabled"]), True))
        return pools

    def parse_pool(self, rows, existing, connection):
        if not isinstance(rows, list):
            raise ValueError("Expected an ordered credential array")
        existing = {row.id: row for row in existing}
        parsed = []
        seen = set()
        for row in rows:
            if not isinstance(row, dict) or row.keys() - {"id", "label", "key", "proxy", "quota", "model_quotas", "rolling_limits",
                                    "model_rolling_limits", "enabled", "managed"}:
                raise ValueError("Invalid credential fields")
            if "id" in row:
                key_id = row["id"]
                if not isinstance(key_id, str) or key_id not in existing or key_id in seen:
                    raise ValueError("Unknown or duplicate credential ID for connection")
                key = row.get("key", existing[key_id].secret)
            else:
                key_id = secrets.token_hex(16)
                key = row.get("key")
            managed = connection.auth == "managed"
            if "managed" in row and row["managed"] is not managed:
                raise ValueError("Credential kind does not match connection authentication")
            if managed and "key" in row and key is not None:
                raise ValueError("Managed accounts must not submit authentication data")
            if managed:
                key = ""
            else:
                if not isinstance(key, str) or not (key := key.strip()):
                    raise ValueError("Enter an upstream API key")
                if not re.fullmatch(r"[!-~]{1,4096}", key):
                    raise ValueError("Enter the API key alone: at most 4096 printable ASCII characters with no internal spaces")
            seen.add(key_id)
            label, proxy = row.get("label"), row.get("proxy")
            enabled = row.get("enabled", True)
            if not isinstance(label, str) or not 1 <= len(label.strip()) <= 128 or not label.isprintable():
                raise ValueError("Enter a printable credential label of 1–128 characters")
            if not isinstance(enabled, bool):
                raise ValueError("Credential enabled state must be a boolean")
            if not managed and self.valid_client(digest(key)):
                raise ValueError("upstream credentials must differ from client credentials")
            if proxy is not None and not isinstance(proxy, str):
                raise ValueError("Select a saved proxy or Direct for the credential")
            models = row.get("model_quotas", {})
            if not isinstance(models, dict) or models.keys() - connection.models.keys():
                raise ValueError("Credential model quotas must refer to configured models")
            rolling_models = row.get("model_rolling_limits", {})
            if not isinstance(rolling_models, dict) or rolling_models.keys() - connection.models.keys():
                raise ValueError("Credential model rolling limits must refer to configured models")
            try:
                quota = Quota.model_validate(row["quota"]) if row.get("quota") is not None else None
                model_quotas = {model: Quota.model_validate(quota) for model, quota in models.items()}
                rolling_values = row.get("rolling_limits", [])
                if not isinstance(rolling_values, list):
                    raise ValueError
                rolling_limits = [RollingLimit.model_validate(limit) for limit in rolling_values]
                if any(not isinstance(limits, list) for limits in rolling_models.values()):
                    raise ValueError
                model_rolling_limits = {model: [RollingLimit.model_validate(limit) for limit in limits]
                                        for model, limits in rolling_models.items()}
            except ValueError:
                raise ValueError("Invalid credential quota or rolling limit") from None
            parsed.append(Credential(key_id, label.strip(), key, proxy, quota, model_quotas,
                                     rolling_limits, model_rolling_limits, enabled, managed))
        return parsed

    def save_roster(self, connection, rows):
        self.db.execute("DELETE FROM managed_accounts WHERE connection=?", (connection,))
        self.db.executemany("""INSERT INTO managed_accounts
            (id,connection,label,enabled,proxy,position,quota,model_quotas,rolling_limits,model_rolling_limits)
            VALUES (?,?,?,?,?,?,?,?,?,?)""", (
            (row.id, connection, row.label, int(row.enabled), row.proxy, position,
             row.quota.model_dump_json() if row.quota else None,
             json.dumps({model: quota.model_dump() for model, quota in row.model_quotas.items()}),
             json.dumps([limit.model_dump() for limit in row.rolling_limits]),
             json.dumps({model: [limit.model_dump() for limit in limits]
                         for model, limits in row.model_rolling_limits.items()}))
            for position, row in enumerate(rows)))

    def create_managed(self, connection, label, proxy=None):
        while True:
            account_id = secrets.token_hex(16)
            if self.db.execute("SELECT 1 FROM upstream_credentials WHERE id=? UNION SELECT 1 FROM managed_accounts WHERE id=?",
                               (account_id, account_id)).fetchone() is None:
                break
        position = self.db.execute("SELECT coalesce(max(position), -1) + 1 FROM managed_accounts WHERE connection=?",
                                   (connection,)).fetchone()[0]
        row = Credential(account_id, label, "", proxy, None, {}, [], {}, False, True)
        with self.db:
            self.db.execute("""INSERT INTO managed_accounts
                (id,connection,label,enabled,proxy,position,quota,model_quotas,rolling_limits,model_rolling_limits)
                VALUES (?,?,?,?,?,?,?,?,?,?)""", (row.id, connection, row.label, 0, proxy, position,
                                                  None, "{}", "[]", "{}"))
        return row

    def managed(self, connection, account_id):
        row = self.db.execute("SELECT * FROM managed_accounts WHERE connection=? AND id=?",
                              (connection, account_id)).fetchone()
        if row is None:
            return None
        return Credential(row["id"], row["label"], "", row["proxy"],
                          Quota.model_validate_json(row["quota"]) if row["quota"] is not None else None,
                          {model: Quota.model_validate(quota) for model, quota in json.loads(row["model_quotas"]).items()},
                          [RollingLimit.model_validate(limit) for limit in json.loads(row["rolling_limits"])],
                          {model: [RollingLimit.model_validate(limit) for limit in limits]
                           for model, limits in json.loads(row["model_rolling_limits"]).items()},
                          bool(row["enabled"]), True)

    def set_managed_proxy(self, connection, account_id, proxy):
        with self.db:
            return self.db.execute("UPDATE managed_accounts SET proxy=? WHERE connection=? AND id=?",
                                   (proxy, connection, account_id)).rowcount == 1

    def set_managed_enabled(self, connection, account_id, enabled):
        with self.db:
            return self.db.execute("UPDATE managed_accounts SET enabled=? WHERE connection=? AND id=?",
                                   (int(enabled), connection, account_id)).rowcount == 1

    def delete_managed(self, connection, account_id):
        with self.db:
            return self.db.execute("DELETE FROM managed_accounts WHERE connection=? AND id=?",
                                   (connection, account_id)).rowcount == 1

    def save_pool(self, connection, rows):
        self.db.execute("DELETE FROM upstream_credentials WHERE connection=?", (connection,))
        self.db.executemany("""INSERT INTO upstream_credentials
            (id,connection,label,secret,proxy,position,quota,model_quotas,rolling_limits,model_rolling_limits)
            VALUES (?,?,?,?,?,?,?,?,?,?)""", (
            (row.id, connection, row.label, row.secret, row.proxy, position,
             row.quota.model_dump_json() if row.quota else None,
             json.dumps({model: quota.model_dump() for model, quota in row.model_quotas.items()}),
             json.dumps([limit.model_dump() for limit in row.rolling_limits]),
             json.dumps({model: [limit.model_dump() for limit in limits]
                         for model, limits in row.model_rolling_limits.items()}))
            for position, row in enumerate(rows)))


class OperatorSessions:
    lifetime = 8 * 60 * 60

    def __init__(self, db):
        self.db = db
        self.checking = False
        self.retry_at = 0

    def get(self, token):
        if not token or len(token) != 43 or not token.isascii():
            return None
        key = digest(token)
        if self.db.execute("SELECT 1 FROM operator_sessions WHERE token_hash=? AND expires_at>?",
                           (key, time.time())).fetchone() is not None:
            return key
        return None

    def revoke(self, key):
        with self.db:
            self.db.execute("DELETE FROM operator_sessions WHERE token_hash=?", (key,))

    def issue(self, previous=None):
        now = time.time()
        token = secrets.token_urlsafe(32)
        with self.db:
            self.db.execute("DELETE FROM operator_sessions WHERE expires_at<=? OR token_hash=?", (now, previous))
            self.db.execute("INSERT INTO operator_sessions (token_hash, expires_at) VALUES (?,?)",
                            (digest(token), now + self.lifetime))
            self.db.execute("DELETE FROM operator_sessions WHERE rowid IN ("
                            "SELECT rowid FROM operator_sessions ORDER BY rowid DESC LIMIT -1 OFFSET 32)")
        return token
