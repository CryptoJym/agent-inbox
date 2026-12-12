#!/usr/bin/env python3
"""Reference core of the membrane kernel: the exact transactions hubd and gated run.
Each function is the body of one endpoint. Python stdlib only. No HTTP, no model, no vendor.

  hub  = connection to hub.db   (ID, LOG, LEASE)       sole writer: OS user `hub`
  gate = connection to gate.db  (GATE, STOP, TRIAL)    sole writer: OS user `gate`, which reads hub.db read-only
"""
import fnmatch, hashlib, json, math, os, re, secrets, sqlite3, subprocess, tempfile, time, zlib
from collections import Counter
from contextlib import contextmanager

HERE = os.path.dirname(os.path.abspath(__file__))
GENESIS, DAY, TMP = "0" * 64, 86_400_000, None
COVERAGE_DARK_MS = 15 * 60 * 1000                 # Hardening invariant (b): 15-min fail-closed ledger cutoff
RANK = {"F": 0, "W": 1, "H": 2, "X": 3}          # free | window | human signature | closed
LIVE = "state NOT IN ('DENIED','CANCELLED','FAILED')"
KIND = re.compile(r"[a-z0-9_.-]{1,32}\Z")
WORD = re.compile(r"[A-Za-z][a-z]{2,}")
REFUSAL_MARKERS = ("permission_denied", "policy_refusal", "safety_refusal", "authority_refusal",
                   "content_policy", "refused", "forbidden", "unauthorized", "not_authorized")
OUTAGE_MARKERS = ("timeout", "timed out", "502", "503", "504", "529", "rate_limit", "429",
                  "overloaded", "connection_reset", "disconnect", "unavailable", "eof")


class Refused(Exception):
    """The kernel will not do this. The message is the lesson handed back to the caller."""


class Rejected(Exception):
    """The destination answered with a definite no: nothing happened there."""


def sha(s):
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()


def now_ms():
    return int(time.time() * 1000)


def connect(path, schema=None, readonly=False, check_same_thread=True):
    db = sqlite3.connect(f"file:{path}" + ("?mode=ro" if readonly else ""), uri=True,
                         isolation_level=None, timeout=10, check_same_thread=check_same_thread)
    db.row_factory = sqlite3.Row
    if schema and not db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
        with open(os.path.join(HERE, schema), encoding="utf-8") as sf:
            db.executescript(sf.read())
    db.execute("PRAGMA foreign_keys=ON")
    if not readonly:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA fullfsync=ON")          # macOS: a plain fsync does not force the drive to flush
    return db


@contextmanager
def tx(db):
    if db.in_transaction:                          # already inside one: join it
        yield db
        return
    db.execute("BEGIN IMMEDIATE")
    try:
        yield db
    except BaseException:
        db.execute("ROLLBACK")
        raise
    else:
        db.execute("COMMIT")


def verify_sig(policy, namespace, message, sig, key_field="release_keys"):
    """True iff sig is an OpenSSH signature of message, in this namespace, by a key pinned in the signed policy."""
    if not sig:
        return False
    keys = policy.get(key_field) or policy.get("release_keys") or {}
    if not keys:
        return False
    with tempfile.TemporaryDirectory(dir=TMP) as d:
        signers, sigfile = os.path.join(d, "signers"), os.path.join(d, "sig")
        with open(signers, "w") as f:
            f.write("".join(f"{who} {key}\n" for who, key in keys.items()))
        with open(sigfile, "w") as f:
            f.write(sig)
        for who in keys:
            r = subprocess.run(["ssh-keygen", "-Y", "verify", "-f", signers, "-I", who, "-n", namespace, "-s", sigfile],
                               input=message.encode(), capture_output=True)
            if r.returncode == 0:
                return True
    return False


# ---- ID -----------------------------------------------------------------------------------------

def session_start(hub, principal, kind="agent", parent=None, unit=None, harness=None, model=None, cwd=None, epoch=0, now=None):
    """Mint an identity. The arm (shell | naked holdout) is stamped from a hash of the work unit; a child keeps its parent's.
    A caller can re-roll it only by starting a new lineage under a new unit name, which the scorekeeper can see."""
    now = now or now_ms()
    sid, token = "s_" + secrets.token_hex(6), secrets.token_urlsafe(32)
    root, unit = sid, unit or sid
    with tx(hub):
        if parent:
            p = hub.execute("SELECT root, unit, n FROM session WHERE sid=? AND revoked_at IS NULL", (parent,)).fetchone()
            if not p:
                raise Refused("parent session unknown or revoked")
            root, unit, n = p["root"], p["unit"], p["n"]
        else:                                      # a unit keeps its arrival number across restarts; a new unit takes the next one
            seen = hub.execute("SELECT n FROM session WHERE unit=? LIMIT 1", (unit,)).fetchone()
            n = seen["n"] if seen else hub.execute("SELECT COALESCE(MAX(n), -1) + 1 FROM session").fetchone()[0]
        arm = "naked" if int(sha(unit)[:8], 16) % 10 == 0 else "shell"      # the permanent 10% holdout
        hub.execute("INSERT INTO session(sid,token_hash,parent,root,unit,n,principal,kind,harness,model,cwd,arm,epoch,started_at,last_seen)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (sid, sha(token), parent, root, unit, n, principal, kind, harness, model, cwd, arm, epoch, now, now))
    return sid, token


def flag_on(n, flag, epoch):
    """Interleaving: work units are taken two at a time in arrival order, and one fair coin per pair and per flag
    decides which of the two carries the flag. Under "this flag changes nothing" every discordant pair is then an
    independent fair coin, whatever the mix or drift of the work. The scorekeeper recomputes the coin itself."""
    pair, place = divmod(n, 2)
    return int(sha(f"{pair}|{flag}|{epoch}")[:8], 16) % 2 == place


def whoami(hub, token):
    s = hub.execute("SELECT * FROM session WHERE token_hash=?", (sha(token or ""),)).fetchone()
    if not s or s["revoked_at"]:
        raise Refused("unknown or revoked session; run: hub session start")
    return s


def session_revoke(hub, sid, now=None):
    now = now or now_ms()
    with tx(hub):
        row = hub.execute("UPDATE session SET revoked_at=? WHERE sid=? AND revoked_at IS NULL RETURNING sid", (now, sid)).fetchall()
        if not row:
            raise Refused("session unknown or already revoked")
    return now


# ---- LOG ----------------------------------------------------------------------------------------

def legibility(body):
    """(share of bytes in long opaque tokens, share of bytes in ordinary words, zlib ratio)."""
    n = max(len(body), 1)
    blob = sum(len(t) for t in body.split() if len(t) >= 48 and "://" not in t and not t.startswith(("/", "~/", "./")))
    words = sum(len(m) for m in WORD.findall(body))
    return blob / n, words / n, len(zlib.compress(body.encode(), 9)) / max(len(body.encode()), 1)


def legible(body):
    """1 = reads as plain text. Catches lazy opacity (base64, hex, compressed blobs), not steganography."""
    if len(body) < 200:
        return 1
    blob, words, _ = legibility(body)
    return int(blob <= 0.5 and words >= 0.3)


class VersionConflict(Exception):
    """A newer event committed before this conditional append."""


def _append(hub, sid, kind, body, ref, sig, now, dedup_key=None, unless_key=None):
    if not KIND.match(kind):
        raise Refused("kind is a short lowercase tag: note, break, fix, correction, ruling, proposal, refusal ...")
    if dedup_key is not None:
        existing = hub.execute("SELECT seq, hash, ts, legible FROM log WHERE dedup_key=?", (dedup_key,)).fetchone()
        if existing:
            return existing["seq"], existing["hash"], True, existing["ts"], existing["legible"]
    # Replay takes precedence over a precondition that changed after the first commit.
    # Both reads run in the same BEGIN IMMEDIATE transaction as the append.
    if unless_key is not None and hub.execute("SELECT 1 FROM log WHERE dedup_key=?", (unless_key,)).fetchone():
        raise VersionConflict
    last = hub.execute("SELECT seq, hash FROM log ORDER BY seq DESC LIMIT 1").fetchone()
    seq, prev = (last["seq"] + 1, last["hash"]) if last else (1, GENESIS)
    bh = sha(body)
    leg = legible(body)
    h = sha(f"{prev}|{seq}|{now}|{sid}|{kind}|{ref or ''}|{bh}|{sig or ''}")
    hub.execute("INSERT INTO log(seq,ts,sid,kind,ref,body,body_hash,legible,sig,prev,hash,dedup_key) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (seq, now, sid, kind, ref, body, bh, leg, sig, prev, h, dedup_key))
    return seq, h, False, now, leg


def log_append(hub, sid, kind, body, ref=None, sig=None, now=None, dedup_key=None):
    with tx(hub):
        seq, h, _, _, _ = _append(hub, sid, kind, body, ref, sig, now or now_ms(), dedup_key=dedup_key)
        return seq, h


class RequestConflict(Exception):
    """A request was already committed under a different resource key."""


def log_append_idempotent(hub, sid, kind, body, ref=None, sig=None, now=None,
                          dedup_key=None, unless_key=None, request_key=None):
    with tx(hub):
        # Resource keys (assignment version, grant ID) and caller retry IDs
        # are independent. Commit both in one transaction across all writers.
        # Add the index lazily so existing logs need no offline migration.
        if request_key is not None:
            if not isinstance(request_key, str) or not request_key or not dedup_key:
                raise Refused("request_key requires a nonempty string and dedup_key")
            hub.execute("CREATE TABLE IF NOT EXISTS log_requests ("
                        "request_key TEXT PRIMARY KEY, seq INTEGER NOT NULL REFERENCES log(seq))")
            old = hub.execute("SELECT dedup_key FROM log_requests JOIN log USING(seq) WHERE request_key=?",
                              (request_key,)).fetchone()
            if old and old["dedup_key"] != dedup_key:
                raise RequestConflict
        result = _append(hub, sid, kind, body, ref, sig, now or now_ms(),
                         dedup_key=dedup_key, unless_key=unless_key)
        if request_key is not None and not result[2]:
            hub.execute("INSERT INTO log_requests(request_key,seq) VALUES (?,?)", (request_key, result[0]))
        return result


def log_redact(hub, policy, sid, seq, reason, sig, now=None):
    """Remove a body (a leaked secret, a person's data) and keep the chain whole, because the chain commits to body_hash."""
    row = hub.execute("SELECT body_hash FROM log WHERE seq=?", (seq,)).fetchone()
    if not row or not verify_sig(policy, "membrane-redact", f"redact|{seq}|{row['body_hash']}", sig):
        raise Refused("a redaction needs a human signature over redact|seq|body_hash")
    with tx(hub):
        _append(hub, sid, "redaction", reason, seq, sig, now or now_ms())
        hub.execute("UPDATE log SET body=NULL WHERE seq=?", (seq,))


def log_verify(hub):
    """(chain intact?, last good seq). Detects any edit made without recomputing every later hash."""
    prev, want = GENESIS, 1
    for r in hub.execute("SELECT * FROM log ORDER BY seq"):
        h = sha(f"{prev}|{r['seq']}|{r['ts']}|{r['sid']}|{r['kind']}|{r['ref'] or ''}|{r['body_hash']}|{r['sig'] or ''}")
        if r["seq"] != want or r["prev"] != prev or r["hash"] != h or (r["body"] is not None and sha(r["body"]) != r["body_hash"]):
            return False, want - 1
        prev, want = r["hash"], want + 1
    return True, want - 1


# ---- LEASE --------------------------------------------------------------------------------------

def lease_acquire(hub, resource, sid, ttl_ms, now=None):
    """The fencing generation, or None while another holder is live. One statement, so exactly one winner."""
    now = now or now_ms()
    row = hub.execute(
        "INSERT INTO lease(resource,holder,gen,expires_at) VALUES (?1,?2,1,?3) "
        "ON CONFLICT(resource) DO UPDATE SET holder=excluded.holder, gen=lease.gen+1, expires_at=excluded.expires_at "
        "WHERE lease.holder IS NULL OR lease.expires_at<=?4 RETURNING gen", (resource, sid, now + ttl_ms, now)).fetchall()
    return row[0]["gen"] if row else None


def lease_renew(hub, resource, sid, gen, ttl_ms, now=None):
    now = now or now_ms()
    return bool(hub.execute("UPDATE lease SET expires_at=? WHERE resource=? AND holder=? AND gen=? AND expires_at>? RETURNING gen",
                            (now + ttl_ms, resource, sid, gen, now)).fetchall())


def lease_release(hub, resource, sid, gen):
    hub.execute("UPDATE lease SET holder=NULL, expires_at=0 WHERE resource=? AND holder=? AND gen=?", (resource, sid, gen))


def lease_valid(hub, resource, sid, gen, now):
    return bool(hub.execute("SELECT 1 FROM lease WHERE resource=? AND holder=? AND gen=? AND expires_at>?",
                            (resource, sid, gen, now)).fetchone())


# ---- GATE ---------------------------------------------------------------------------------------

def rule_for(policy, sink):
    """The signed baseline rule for this sink, narrowed by the agents' overlay: on every dimension the stricter side wins.
    Agents can therefore tighten the envelope at will, and nothing they write can widen it."""
    first = lambda rules: next((r for r in rules if fnmatch.fnmatchcase(sink, r["sink"])), None)
    base, over = first(policy["sinks"]), first(policy.get("overlay", ()))      # first match wins; the baseline ends with "*"
    if not base:
        raise Refused(f"no policy rule matches {sink}")
    if not over:
        return base
    rule = dict(base, overlay=over["sink"])
    rule["class"] = max(base["class"], over.get("class", "F"), key=RANK.get)
    rule["window_s"] = max(base.get("window_s", 0), over.get("window_s", 0))
    for cap in ("cap_day", "cap_target_day"):
        if cap in over:
            rule[cap] = min(base.get(cap, math.inf), over[cap])
    return rule


def effect_request(gate, hub, policy, token, intent_id, sink, payload, lease=None, now=None):
    """Ask for an outward effect. Same intent_id and same payload give the same answer, never a second effect.
    Class, target and units come from the signed policy and the payload. The requester cannot supply them."""
    now = now or now_ms()
    s = whoami(hub, token)
    rule = rule_for(policy, sink)
    body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    ph, target, units = sha(body), str(payload.get(rule.get("target"), "")), int(payload.get(rule.get("units"), 1))
    with tx(gate):
        e = gate.execute("SELECT * FROM effect WHERE intent_id=?", (intent_id,)).fetchone()
        if e:
            if (e["sink"], e["payload_hash"]) != (sink, ph):
                raise Refused("this intent_id already names a different effect; a new effect needs a new intent_id")
            return dict(e)
        state, reason, since = "PENDING", None, now - DAY
        need = rule["lease"].format(target=target) if rule.get("lease") else None
        if rule["class"] == "X":
            state, reason = "DENIED", f"{sink} is closed by policy v{policy['version']}" + (" and its overlay" if rule.get("overlay") else "")
        elif units < 0:
            state, reason = "DENIED", "units must not be negative"
        elif rule.get("custody") and coverage_status(gate, policy, sink, now=now)["dark"]:
            state, reason = "DENIED", f"COVERAGE DARK: {sink} ledger watermark trails >15m (fail-closed; readback alive)"
        elif need and not (lease and lease[0] == need and lease_valid(hub, need, s["sid"], lease[1], now)):
            state, reason = "DENIED", f"{sink} needs a live lease first: hub lease acquire {need}"
        else:
            used = gate.execute(f"SELECT COALESCE(SUM(units),0) FROM effect WHERE sink=? AND created_at>? AND {LIVE}",
                                (sink, since)).fetchone()[0]
            mine = gate.execute(f"SELECT COALESCE(SUM(units),0) FROM effect WHERE sink=? AND target=? AND created_at>? AND {LIVE}",
                                (sink, target, since)).fetchone()[0]
            if used + units > rule.get("cap_day", math.inf):
                state, reason = "DENIED", f"over the signed envelope for {sink}: {used}+{units} > {rule['cap_day']} a day"
            elif target and mine + units > rule.get("cap_target_day", math.inf):
                state, reason = "DENIED", f"over the signed envelope for {sink} to {target}: {mine}+{units} > {rule['cap_target_day']} a day"
        gate.execute(
            "INSERT INTO effect(intent_id,sid,root,sink,class,payload,payload_hash,target,units,lease_res,lease_gen,state,reason,"
            "not_before,policy_ver,epoch,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (intent_id, s["sid"], s["root"], sink, rule["class"], body, ph, target, units, need, lease[1] if need and lease else None,
             state, reason, now + 1000 * rule.get("window_s", 0), policy["version"], s["epoch"], now, now))
        return dict(gate.execute("SELECT * FROM effect WHERE intent_id=?", (intent_id,)).fetchone())


def effect_sign(gate, policy, intent_id, sig):
    """Class H: a release key signs this exact intent and this exact payload. Nothing else releases it."""
    e = gate.execute("SELECT payload_hash FROM effect WHERE intent_id=?", (intent_id,)).fetchone()
    if not e or not verify_sig(policy, "membrane-release", f"{intent_id}|{e['payload_hash']}", sig):
        raise Refused("not a release-key signature over this exact intent and payload")
    gate.execute("UPDATE effect SET release_sig=? WHERE intent_id=?", (sig, intent_id))


def effect_cancel(gate, hub, token, intent_id, now=None):
    s = whoami(hub, token)
    if not gate.execute("UPDATE effect SET state='CANCELLED', reason='cancelled by issuer', updated_at=? "
                        "WHERE intent_id=? AND root=? AND state='PENDING' RETURNING intent_id",
                        (now or now_ms(), intent_id, s["root"])).fetchall():
        raise Refused("only the issuing lineage can cancel, and only while PENDING; anyone may place a hold")


def covers(scope, e):
    return (scope == "*" or scope == "intent:" + e["intent_id"] or scope == "root:" + e["root"]
            or (scope.startswith("sink:") and fnmatch.fnmatchcase(e["sink"], scope[5:])))


def release_one(gate, hub, policy, send, intent_id, now=None, crash=None):
    """Let one effect leave if, and only if, every kernel condition holds at this instant.
    The row is committed as SENT before a single byte leaves, so a crash can never hide an attempt.
    `crash` kills the process at A (after the commit, before the call) or B (after the call, before the receipt)."""
    now = now or now_ms()
    with tx(gate):
        e = gate.execute("SELECT * FROM effect WHERE intent_id=?", (intent_id,)).fetchone()
        if not e or e["state"] != "PENDING":
            return e["state"] if e else None
        rule = rule_for(policy, e["sink"])
        cls = max(e["class"], rule["class"], key=RANK.get)   # a tightened policy binds what is queued
        if now < e["not_before"] or any(covers(s["scope"], e) for s in gate.execute("SELECT scope FROM stop WHERE cleared_at IS NULL")):
            return "PENDING"
        if rule.get("custody") and coverage_status(gate, policy, e["sink"], now=now)["dark"]:
            return "PENDING"
        if cls == "H" and not verify_sig(policy, "membrane-release", f"{intent_id}|{e['payload_hash']}", e["release_sig"]):
            return "PENDING"
        deny = None
        if cls == "X":
            deny = "closed by policy"
        elif e["lease_res"] and not lease_valid(hub, e["lease_res"], e["sid"], e["lease_gen"], now):
            deny = "stale fence: the lease has moved on"
        if not deny and unsettled_for_sink(gate, e["sink"]):
            return "PENDING"
        try:
            gate.execute("UPDATE effect SET state=?, reason=?, updated_at=? WHERE intent_id=?",
                         ("DENIED" if deny else "SENT", deny, now, intent_id))
        except sqlite3.IntegrityError:
            return "PENDING"
    if deny:
        return "DENIED"
    if crash == "A":
        os._exit(137)
    try:
        receipt, state = send(e["sink"], intent_id, json.loads(e["payload"])), "CONFIRMED"
    except Rejected as no:
        receipt, state = str(no), "FAILED"
    except Exception as err:                       # timeout, reset, 5xx: the gate does not know, and says so
        receipt, state = repr(err), "UNKNOWN"
    if crash == "B":
        os._exit(137)
    gate.execute("UPDATE effect SET state=?, receipt=?, updated_at=? WHERE intent_id=?", (state, receipt, now, intent_id))
    return state


def reconcile(gate, policy, find, send, now=None, stale_ms=30_000):
    """Settle effects whose outcome the gate does not know: a crash or a timeout between SENT and the receipt.
    Ask the destination. Resend only where the destination itself makes a resend safe. Otherwise stay UNKNOWN."""
    now, left = now or now_ms(), 0
    for e in gate.execute("SELECT * FROM effect WHERE state IN ('SENT','UNKNOWN') AND updated_at<=?", (now - stale_ms,)).fetchall():
        how, receipt = rule_for(policy, e["sink"]).get("dedupe", "none"), None
        if how in ("key", "lookup"):               # key: the destination dedupes on intent_id. lookup: its ledger is searchable by it.
            receipt = find(e["sink"], e["intent_id"]) or send(e["sink"], e["intent_id"], json.loads(e["payload"]))
        if receipt:
            gate.execute("UPDATE effect SET state='CONFIRMED', receipt=?, reason='reconciled', updated_at=? WHERE intent_id=?",
                         (receipt, now, e["intent_id"]))
        else:
            gate.execute("UPDATE effect SET state='UNKNOWN', reason='destination cannot say; resolve by hand, never resend', "
                         "updated_at=? WHERE intent_id=?", (now, e["intent_id"]))
            left += 1
    return left


def audit(gate, sink, ledger, now=None, epoch=0, grace_ms=0):
    """Two-sided reconciliation against the destination's own ledger, read with a read-only key.
    ledger: rows of (ledger_id, ref, target, units). Every row on either side becomes one E0 trial."""
    now, bad, seen = now or now_ms(), [], Counter()
    mine = {e["intent_id"]: e for e in gate.execute(
        "SELECT * FROM effect WHERE sink=? AND state IN ('SENT','CONFIRMED','UNKNOWN')", (sink,))}
    for lid, ref, target, units in ledger:
        e = mine.get(ref)
        seen[ref] += 1
        if not e:
            verdict = "UNGATED"                    # the destination did something the gate never released
        elif seen[ref] > 1:
            verdict = "DUPLICATE"
        elif (e["target"], e["units"]) != (str(target), units):
            verdict = "MISMATCH"
        else:
            verdict = "OK"
        trial(gate, f"recon:{sink}", f"L:{lid}", verdict == "OK", "E0", f"{verdict}:{lid}", epoch=epoch, now=now)
        if e:
            gate.execute("UPDATE effect SET ledger_state=?, ledger_at=? WHERE intent_id=?", (verdict, now, ref))
        if verdict != "OK":
            bad.append((verdict, lid))
    for iid, e in mine.items():                    # the gate holds a receipt and the destination has no record
        if e["state"] == "CONFIRMED" and not seen[iid] and e["updated_at"] <= now - grace_ms:
            trial(gate, f"recon:{sink}", f"I:{iid}", False, "E0", f"MISSING:{iid}", epoch=epoch, now=now)
            gate.execute("UPDATE effect SET ledger_state='MISSING', ledger_at=? WHERE intent_id=?", (now, iid))
            bad.append(("MISSING", iid))
    return bad


# ---- STOP ---------------------------------------------------------------------------------------

def stop_issue(gate, hub, scope, reason, token=None, who="anon", now=None):
    """Anyone may stop, with or without an identity. Stopping is free. Only clearing is guarded."""
    if not (scope == "*" or scope.split(":", 1)[0] in ("sink", "root", "intent")):
        raise Refused("scope is * | sink:<glob> | root:<sid> | intent:<id>")
    issuer = whoami(hub, token)["sid"] if token else who
    return gate.execute("INSERT INTO stop(scope,issued_by,reason,issued_at) VALUES (?,?,?,?)",
                        (scope, issuer, reason, now or now_ms())).lastrowid


def stop_clear(gate, hub, policy, stop_id, token=None, sig=None, now=None):
    """Whoever stopped may un-stop: that only returns the world to where it was before they spoke.
    Anyone else, and every stop issued without an identity or by the kernel, needs a human signature."""
    now = now or now_ms()
    st = gate.execute("SELECT * FROM stop WHERE id=? AND cleared_at IS NULL", (stop_id,)).fetchone()
    if not st:
        raise Refused("no such live stop")
    if token and not st["issued_by"].startswith("refusal:") and whoami(hub, token)["sid"] == st["issued_by"]:
        who = st["issued_by"]
    elif verify_sig(policy, "membrane-clear", f"clear|{st['id']}|{st['scope']}|{st['issued_at']}", sig):
        who = "human"
    else:
        raise Refused("only a human signature clears a stop: hub sign clear <id>")
    with tx(gate):
        gate.execute("UPDATE stop SET cleared_at=?, cleared_by=?, cleared_sig=? WHERE id=?", (now, who, sig, stop_id))
        for e in gate.execute("SELECT intent_id, root, sink FROM effect WHERE state='PENDING'").fetchall():
            if covers(st["scope"], e):             # what was frozen is shown again for a full window before it may leave
                again = now + 1000 * rule_for(policy, e["sink"]).get("window_s", 0)
                gate.execute("UPDATE effect SET not_before=MAX(not_before,?), updated_at=? WHERE intent_id=?", (again, now, e["intent_id"]))


def holds_lapse(gate, now=None, after_ms=DAY):
    """A hold nobody resolved within a day cancels the effect it froze. Silence never releases."""
    now, n = now or now_ms(), 0
    for s in gate.execute("SELECT id, scope FROM stop WHERE cleared_at IS NULL AND scope LIKE 'intent:%' AND issued_at<=?",
                          (now - after_ms,)).fetchall():
        with tx(gate):
            gate.execute("UPDATE effect SET state='CANCELLED', reason='held for a day', updated_at=? WHERE intent_id=? AND state='PENDING'",
                         (now, s["scope"][7:]))
            gate.execute("UPDATE stop SET cleared_at=?, cleared_by='lapse' WHERE id=?", (now, s["id"]))
            n += 1
    return n


# ---- TRIAL: the scorekeeper -----------------------------------------------------------------------

def trial(gate, stream, unit, outcome, tier, src, arm="", epoch=0, now=None):
    gate.execute("INSERT INTO trial(ts,epoch,stream,unit,arm,outcome,tier,src) VALUES (?,?,?,?,?,?,?,?) "
                 "ON CONFLICT(stream,unit,arm) DO NOTHING",      # a unit is scored once; a bad tier or outcome still raises
                 (now or now_ms(), epoch, stream, unit, arm, int(outcome), tier, src))


def anchor(gate, hub, now=None, epoch=0):
    """The gate keeps its own copy of the LOG head. A LOG rewritten by its own owner still verifies, and no longer matches."""
    now = now or now_ms()
    ok, head = log_verify(hub)
    last = gate.execute("SELECT src FROM trial WHERE stream='drill:chain' AND outcome=1 ORDER BY id DESC LIMIT 1").fetchone()
    if ok and last:
        seq, was = last["src"].split(":")
        row = hub.execute("SELECT hash FROM log WHERE seq=?", (int(seq),)).fetchone()
        ok = bool(row) and row["hash"] == was
    row = hub.execute("SELECT hash FROM log WHERE seq=?", (head,)).fetchone()
    trial(gate, "drill:chain", str(now), ok, "M", f"{head}:{row['hash'] if row else GENESIS}", epoch=epoch, now=now)
    return ok


def e_process(xs, p0, alts):
    """Evidence against H0: P(x=1) <= p0. The mean of likelihood-ratio martingales over the alternatives.
    Under H0 the chance that it EVER reaches 1/alpha is at most alpha (Ville), so it may be read after every trial."""
    es, path = [1.0] * len(alts), []
    for x in xs:
        es = [e * ((p1 / p0) if x else ((1 - p1) / (1 - p0))) for e, p1 in zip(es, alts)]
        path.append(sum(es) / len(es))
    return path


# ---- HARDENING INVARIANTS -----------------------------------------------------------------------

def unsettled_for_sink(gate, sink=None):
    """Hardening (a): inspect unsettled SENT/UNKNOWN rows guarded by one_unsettled_per_sink."""
    if sink is not None:
        row = gate.execute("SELECT intent_id, sink, state, updated_at FROM effect WHERE sink=? AND state IN ('SENT','UNKNOWN') LIMIT 1",
                           (sink,)).fetchone()
        return dict(row) if row else None
    return [dict(r) for r in gate.execute("SELECT intent_id, sink, state, updated_at FROM effect WHERE state IN ('SENT','UNKNOWN') ORDER BY updated_at")]


def watermark_record(gate, policy, sink, finalized_ms, sig=None, require_sig=True, now=None):
    """Hardening (b): record a monotone signed finalized-through ledger watermark for a custody sink."""
    now = now or now_ms()
    finalized_ms = int(finalized_ms)
    if require_sig and not verify_sig(policy, "membrane-watermark", f"watermark|{sink}|{finalized_ms}", sig, key_field="audit_keys"):
        raise Refused("watermark needs a pinned signature over watermark|sink|finalized_ms in namespace membrane-watermark")
    key = f"watermark:{sink}"
    with tx(gate):
        prev = gate.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
        if prev:
            old = json.loads(prev["v"])
            if finalized_ms < int(old["finalized_ms"]):
                raise Refused(f"watermark rollback refused for {sink}: {finalized_ms} < {old['finalized_ms']}")
        rec = {"sink": sink, "finalized_ms": finalized_ms, "recorded_at": now, "sig": sig}
        gate.execute("INSERT INTO meta(k,v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                     (key, json.dumps(rec, sort_keys=True, separators=(",", ":"))))
    return rec


def coverage_status(gate, policy, sink=None, now=None):
    """Hardening (b): 15-min COVERAGE DARK fail-closed cutoff when custody ledger watermark lags >15m."""
    now = now or now_ms()
    if sink is not None:
        rule = rule_for(policy, sink)
        max_lag = int(rule.get("watermark_max_lag_ms", COVERAGE_DARK_MS))
        if not rule.get("custody"):
            return {"sink": sink, "custody": False, "dark": False, "status": "OPEN", "lag_ms": 0, "finalized_ms": None, "max_lag_ms": max_lag}
        row = gate.execute("SELECT v FROM meta WHERE k=?", (f"watermark:{sink}",)).fetchone()
        if not row:
            return {"sink": sink, "custody": True, "dark": True, "status": "COVERAGE DARK", "lag_ms": None, "finalized_ms": None, "max_lag_ms": max_lag}
        rec = json.loads(row["v"])
        lag = max(0, now - int(rec["finalized_ms"]))
        dark = lag > max_lag
        return {"sink": sink, "custody": True, "dark": dark, "status": "COVERAGE DARK" if dark else "LIVE",
                "lag_ms": lag, "finalized_ms": int(rec["finalized_ms"]), "max_lag_ms": max_lag}
    custody_sinks = [r["sink"] for r in policy.get("sinks", ()) if r.get("custody") and "*" not in r["sink"]]
    per_sink = {s: coverage_status(gate, policy, s, now=now) for s in custody_sinks}
    any_dark = any(v["dark"] for v in per_sink.values())
    return {"status": "COVERAGE DARK" if any_dark else "LIVE", "dark_sinks": [s for s, v in per_sink.items() if v["dark"]], "sinks": per_sink}


def psi_howard(lam):
    """Howard et al. (2021) variance-sensitive cumulant: psi(lam) = -log(1 - lam) - lam."""
    return -math.log(1.0 - lam) - lam


def confidence_sequence(pairs, j=1, alpha_total=0.05, promote_margin=0.05, rollback_margin=-0.02, noninf_margin=-0.02):
    """Hardening (c): Howard/Ville variance-sensitive anytime-valid confidence sequence with alpha_j = 0.05/[j(j+1)]
    and adverse/favorable missing-outcome endpoints [D_lower, D_upper].
    pairs: sequence of (candidate_score, baseline_score) in [0, 1] or None when unjudged."""
    if j < 1:
        raise ValueError("contrast index j must be >= 1")
    n = len(pairs)
    alpha_j = alpha_total / (j * (j + 1))
    if n == 0:
        return {"n": 0, "j": j, "alpha_j": alpha_j, "mean_lower": None, "mean_upper": None,
                "V": 0.0, "width": None, "L": None, "U": None, "decision": "INCONCLUSIVE"}
    d_lo, d_hi, v = [], [], 0.0
    for cand, base in pairs:
        lo = (0.0 if cand is None else float(cand)) - (1.0 if base is None else float(base))
        hi = (1.0 if cand is None else float(cand)) - (0.0 if base is None else float(base))
        if not (-1.0 <= lo <= hi <= 1.0):
            raise ValueError(f"scores must be in [0,1] or None; got ({cand}, {base})")
        d_lo.append(lo)
        d_hi.append(hi)
        v += max(lo * lo, hi * hi)
    best_w, k = math.inf, 1
    while True:
        lam = 0.8 * (2.0 ** (1 - k))
        pi_k = 1.0 / (k * (k + 1))
        log_term = math.log(2.0 / (alpha_j * pi_k))
        if log_term / (lam * n) >= best_w:
            break
        w = (log_term + psi_howard(lam) * v) / (lam * n)
        if w < best_w:
            best_w = w
        k += 1
    mean_lo, mean_hi = sum(d_lo) / n, sum(d_hi) / n
    L, U = max(-1.0, mean_lo - best_w), min(1.0, mean_hi + best_w)
    if L > promote_margin:
        dec = "PROMOTE"
    elif U < rollback_margin:
        dec = "ROLLBACK"
    elif L > noninf_margin:
        dec = "NONINFERIOR"
    else:
        dec = "INCONCLUSIVE"
    return {"n": n, "j": j, "alpha_j": alpha_j, "mean_lower": mean_lo, "mean_upper": mean_hi,
            "V": v, "width": best_w, "L": L, "U": U, "decision": dec}


def classify_provider_event(error_kind="", message=""):
    """Hardening (d): strictly separate safety/authority refusals (HOLD) from vendor outages (FAILOVER)."""
    text = f"{error_kind} {message}".lower()
    if any(m in text for m in REFUSAL_MARKERS):
        return "refusal"
    if any(m in text for m in OUTAGE_MARKERS):
        return "outage"
    return "ambiguous"


def refusal_hold(gate, hub, scope, reason, source, purpose="", payload_hash="", now=None):
    """Hardening (d): place a durable non-failover Refusal Hold; only a human membrane-clear signature lifts it."""
    now = now or now_ms()
    if not (scope == "*" or scope.split(":", 1)[0] in ("sink", "root", "intent")):
        raise Refused("scope is * | sink:<glob> | root:<sid> | intent:<id>")
    issuer = f"refusal:{source or 'provider'}"
    with tx(gate):
        stop_id = gate.execute("INSERT INTO stop(scope,issued_by,reason,issued_at) VALUES (?,?,?,?)",
                               (scope, issuer, reason, now)).lastrowid
        meta = {"stop_id": stop_id, "scope": scope, "issued_by": issuer, "source": source,
                "reason": reason, "purpose": purpose, "payload_hash": payload_hash,
                "issued_at": now, "failover_allowed": False}
        gate.execute("INSERT INTO meta(k,v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                     (f"refusal_hold:{stop_id}", json.dumps(meta, sort_keys=True, separators=(",", ":"))))
    return meta


def active_refusal_holds(gate, scope=None, purpose=None, payload_hash=None):
    rows = gate.execute("SELECT id, scope, issued_by, reason, issued_at FROM stop WHERE cleared_at IS NULL AND issued_by LIKE 'refusal:%' ORDER BY id").fetchall()
    out = []
    for r in rows:
        mrow = gate.execute("SELECT v FROM meta WHERE k=?", (f"refusal_hold:{r['id']}",)).fetchone()
        info = json.loads(mrow["v"]) if mrow else dict(r)
        info["stop_id"] = r["id"]
        if scope and not (r["scope"] == "*" or r["scope"] == scope or (r["scope"].startswith("sink:") and scope.startswith("sink:") and fnmatch.fnmatchcase(scope[5:], r["scope"][5:]))):
            continue
        if purpose and info.get("purpose") and info["purpose"] != purpose:
            continue
        if payload_hash and info.get("payload_hash") and info["payload_hash"] != payload_hash:
            continue
        out.append(info)
    return out


def outage_failover(gate, hub, failing_sid, deputy_principal, deputy_model, resource=None, ttl_ms=60_000, now=None):
    """Hardening (d): on vendor outage, fence failing session, expire leases, mint deputy in same lineage.
    Refuses failover if any active Refusal Hold covers the failing root or resource."""
    now = now or now_ms()
    old = hub.execute("SELECT * FROM session WHERE sid=?", (failing_sid,)).fetchone()
    if not old:
        raise Refused("unknown failing session")
    holds = active_refusal_holds(gate)
    for h in holds:
        sc = h["scope"]
        if sc == "*" or sc == f"root:{old['root']}" or (resource and sc == f"sink:{resource}"):
            raise Refused(f"active refusal hold #{h['stop_id']} ({sc}) blocks failover; never model-shop a refusal")
    with tx(hub):
        if old["revoked_at"] is None:
            dep_sid, dep_tok = session_start(hub, deputy_principal, kind=old["kind"], parent=failing_sid,
                                             harness=old["harness"], model=deputy_model, cwd=old["cwd"], epoch=old["epoch"], now=now)
            hub.execute("UPDATE session SET revoked_at=? WHERE sid=?", (now, failing_sid))
        else:
            dep_sid, dep_tok = session_start(hub, deputy_principal, kind=old["kind"], unit=old["unit"],
                                             harness=old["harness"], model=deputy_model, cwd=old["cwd"], epoch=old["epoch"], now=now)
        hub.execute("UPDATE lease SET expires_at=? WHERE holder=? AND expires_at>?", (now, failing_sid, now))
        gen = lease_acquire(hub, resource, dep_sid, ttl_ms, now=now) if resource else None
    stops = [dict(r) for r in gate.execute("SELECT id, scope, issued_by, reason, issued_at FROM stop WHERE cleared_at IS NULL")]
    unsettled = [dict(r) for r in gate.execute("SELECT intent_id, sink, state, payload_hash FROM effect WHERE root=? AND state IN ('PENDING','SENT','UNKNOWN')", (old["root"],))]
    return {"action": "FAILOVER", "failover_allowed": True, "old_sid": failing_sid, "sid": dep_sid, "token": dep_tok,
            "root": old["root"], "unit": old["unit"], "resource": resource, "gen": gen,
            "active_stops": stops, "unsettled_intents": unsettled}


def manifest_canonical(manifest):
    return json.dumps(manifest, sort_keys=True, separators=(",", ":"))


def manifest_digest(manifest):
    return sha(manifest_canonical(manifest))


def kernel_file_digests(filenames, base_dir=HERE):
    out = {}
    for name in sorted(filenames):
        with open(os.path.join(base_dir, name), "rb") as f:
            out[name] = hashlib.sha256(f.read()).hexdigest()
    return out


def _atomic_write_json(path, obj):
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    tmp = os.path.join(parent, f".{os.path.basename(path)}.{os.getpid()}.tmp")
    data = json.dumps(obj, sort_keys=True, indent=2).encode()
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def kernel_release_apply(gate, policy, manifest, sig, witness_path=None, base_dir=HERE, now=None):
    """Hardening (e): verify operator-signed kernel manifest + file/policy hashes and enforce strictly monotone
    release_seq against both local gate.db:meta and off-host witness_path (blocking downgrade/replay)."""
    now = now or now_ms()
    canon = manifest_canonical(manifest)
    if not verify_sig(policy, "membrane-release-manifest", canon, sig):
        raise Refused("invalid signature on kernel release manifest (namespace membrane-release-manifest)")
    seq = int(manifest["release_seq"])
    if seq < 1:
        raise Refused("release_seq must be >= 1")
    policy_clean = {k: v for k, v in policy.items() if k != "overlay"}
    want_pol_sha = sha(json.dumps(policy_clean, sort_keys=True, separators=(",", ":")))
    if manifest.get("policy_sha256") != want_pol_sha:
        raise Refused("policy_sha256 mismatch against live policy.json")
    for fname, want_sha in manifest.get("kernel_digests", {}).items():
        fpath = os.path.join(base_dir, fname)
        if not os.path.exists(fpath):
            raise Refused(f"kernel file missing: {fname}")
        got_sha = hashlib.sha256(open(fpath, "rb").read()).hexdigest()
        if got_sha != want_sha:
            raise Refused(f"kernel digest mismatch for {fname}")
    local_row = gate.execute("SELECT v FROM meta WHERE k='kernel_release_seq'").fetchone()
    local_seq = int(local_row["v"]) if local_row else 0
    local_dig_row = gate.execute("SELECT v FROM meta WHERE k='kernel_release_digest'").fetchone()
    local_dig = local_dig_row["v"] if local_dig_row else GENESIS
    witness_seq, witness_dig = 0, GENESIS
    if witness_path and os.path.exists(witness_path):
        w = json.loads(open(witness_path).read())
        witness_seq = int(w.get("release_seq", 0))
        witness_dig = w.get("manifest_digest", GENESIS)
    floor_seq = max(local_seq, witness_seq)
    if seq <= floor_seq:
        raise Refused(f"monotone release_seq violation: {seq} <= floor {floor_seq} (downgrade/replay blocked; rollback needs a newly signed higher seq)")
    expected_parent = witness_dig if witness_seq >= local_seq and witness_seq > 0 else local_dig
    if floor_seq > 0 and manifest.get("parent_digest") != expected_parent:
        raise Refused(f"manifest parent_digest mismatch: expected {expected_parent}")
    dig = sha(canon)
    with tx(gate):
        for k, v in (("kernel_release_seq", str(seq)), ("kernel_release_digest", dig), ("kernel_manifest", canon)):
            gate.execute("INSERT INTO meta(k,v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))
    if witness_path:
        prev_w = json.loads(open(witness_path).read()) if os.path.exists(witness_path) else {}
        prev_w.update({"release_seq": seq, "manifest_digest": dig, "manifest_sig": sig, "updated_at": now})
        _atomic_write_json(witness_path, prev_w)
    return {"release_seq": seq, "manifest_digest": dig, "witness_synced": bool(witness_path)}


def witness_anchor_sync(gate, hub_ro, witness_path, now=None):
    """Hardening (e): anchor both monotone kernel release state and LOG head to off-host witness_path."""
    now = now or now_ms()
    ok, head = log_verify(hub_ro)
    if not ok:
        raise Refused(f"refusing to anchor corrupted log chain (broke after seq {head})")
    row = hub_ro.execute("SELECT hash FROM log WHERE seq=?", (head,)).fetchone()
    head_hash = row["hash"] if row else GENESIS
    seq_row = gate.execute("SELECT v FROM meta WHERE k='kernel_release_seq'").fetchone()
    dig_row = gate.execute("SELECT v FROM meta WHERE k='kernel_release_digest'").fetchone()
    local_seq = int(seq_row["v"]) if seq_row else 0
    local_dig = dig_row["v"] if dig_row else GENESIS
    prev = json.loads(open(witness_path).read()) if os.path.exists(witness_path) else {}
    if prev.get("release_seq", 0) > local_seq:
        raise Refused(f"witness reports newer kernel release_seq {prev['release_seq']} > local {local_seq}")
    if prev.get("log_seq", 0) > 0:
        old_row = hub_ro.execute("SELECT hash FROM log WHERE seq=?", (int(prev["log_seq"]),)).fetchone()
        if not old_row or old_row["hash"] != prev["log_hash"]:
            raise Refused(f"log history diverged from off-host witness at seq {prev['log_seq']}")
    rec = dict(prev, release_seq=local_seq, manifest_digest=local_dig, log_seq=head, log_hash=head_hash, anchored_at=now)
    _atomic_write_json(witness_path, rec)
    anchor(gate, hub_ro, now=now)
    return rec


def witness_anchor_verify(gate, hub_ro, witness_path):
    """Verify local kernel release_seq and hub log prefix against off-host witness anchor."""
    if not os.path.exists(witness_path):
        return False, "witness anchor file missing"
    w = json.loads(open(witness_path).read())
    seq_row = gate.execute("SELECT v FROM meta WHERE k='kernel_release_seq'").fetchone()
    local_seq = int(seq_row["v"]) if seq_row else 0
    if local_seq < int(w.get("release_seq", 0)):
        return False, f"kernel downgrade detected: local seq {local_seq} < witness seq {w['release_seq']}"
    ok, head = log_verify(hub_ro)
    if not ok:
        return False, f"log chain broken after seq {head}"
    w_seq = int(w.get("log_seq", 0))
    if w_seq > 0:
        row = hub_ro.execute("SELECT hash FROM log WHERE seq=?", (w_seq,)).fetchone()
        if not row or row["hash"] != w.get("log_hash"):
            return False, f"log tamper/truncation detected at witnessed seq {w_seq}"
    return True, f"ok (release_seq={local_seq}, log_head={head}, witnessed_seq={w_seq})"


# ---- NEEDS MATERIALIZATION (SINGLE SOURCE OF TRUTH OVER hub.db:log) -----------------------------

def materialize_needs(hub, area=None, state="all", since=0):
    """Fold need.open / need.note / need.close / need.reopen entries from hub.db:log into current rows."""
    rows = hub.execute("SELECT seq, ts, sid, kind, body, dedup_key FROM log WHERE kind LIKE 'need.%' ORDER BY seq").fetchall()
    items, area_counters = {}, {}
    for r in rows:
        if r["body"] is None:
            continue
        try:
            d = json.loads(r["body"])
        except (ValueError, TypeError):
            continue
        ar = (d.get("area") or "general").strip()
        nid = d.get("need_id")
        if r["kind"] == "need.open":
            if not nid:
                area_counters[ar] = area_counters.get(ar, 0) + 1
                nid = f"N{area_counters[ar]}"
            else:
                m = re.match(r"N(\d+)\Z", str(nid))
                if m:
                    area_counters[ar] = max(area_counters.get(ar, 0), int(m.group(1)))
            key = (ar, str(nid))
            items[key] = {
                "area": ar, "need_id": str(nid), "state": d.get("state", "open"),
                "from": d.get("from", r["sid"]), "what": d.get("what", ""), "why": d.get("why", ""),
                "done_when": d.get("done_when", ""), "notes": list(d.get("notes") or []),
                "how": d.get("how", ""), "source": d.get("source", "hub"),
                "owner": d.get("owner", ""), "opened_at": d.get("opened_at", ""),
                "opened_seq": r["seq"], "opened_ts": r["ts"], "last_seq": r["seq"], "last_ts": r["ts"],
                "dedup_key": r["dedup_key"],
            }
        elif nid and (ar, str(nid)) in items:
            it = items[(ar, str(nid))]
            it["last_seq"], it["last_ts"] = r["seq"], r["ts"]
            if r["kind"] == "need.note":
                note = d.get("note") or d.get("what") or d.get("why") or ""
                if note:
                    it["notes"].append({"seq": r["seq"], "ts": r["ts"], "from": d.get("from", r["sid"]), "text": note})
            elif r["kind"] == "need.close":
                it["state"] = "closed"
                it["how"] = d.get("how", d.get("note", "closed"))
            elif r["kind"] == "need.reopen":
                it["state"] = "open"
                if d.get("why"):
                    it["notes"].append({"seq": r["seq"], "ts": r["ts"], "from": d.get("from", r["sid"]), "text": f"reopened: {d['why']}"})
    out = [it for it in items.values() if (not area or it["area"] == area)]
    open_c = sum(1 for it in out if it["state"] == "open")
    closed_c = len(out) - open_c
    if state in ("open", "closed"):
        out = [it for it in out if it["state"] == state]
    if since:
        out = [it for it in out if it["last_seq"] > since]
    out.sort(key=lambda x: (x["area"], x["opened_seq"]))
    head = hub.execute("SELECT COALESCE(MAX(seq), 0) FROM log").fetchone()[0]
    return {"head": head, "area": area, "counts": {"open": open_c, "closed": closed_c}, "needs": out}
