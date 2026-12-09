-- hub.db : what agents SAY and HOLD.  Sole writer: OS user `hub` (hubd).  Read-only to OS user `gate`.
-- Every connection sets: PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;
PRAGMA journal_mode = WAL;

-- ID --------------------------------------------------------------------------------------------
CREATE TABLE session (
  sid         TEXT PRIMARY KEY,              -- public handle
  token_hash  TEXT NOT NULL UNIQUE,          -- sha256(bearer token); the token itself is never stored
  parent      TEXT REFERENCES session(sid),  -- who spawned it; NULL when a launcher, a schedule or a person did
  root        TEXT NOT NULL,                 -- top of the lineage
  unit        TEXT NOT NULL,                 -- the work unit (lane) the lineage serves; the holdout arm is hashed from it
  n           INTEGER NOT NULL,              -- arrival number of the work unit; units 2k and 2k+1 form pair k for every live trial
  principal   TEXT NOT NULL,                 -- the machine, taken by hubd from the TCP peer address, never from the request
  kind        TEXT NOT NULL CHECK (kind IN ('human','agent','probe','kernel')),
  harness     TEXT, model TEXT, cwd TEXT,    -- reported by the harness hook; attribution, not authority
  arm         TEXT NOT NULL CHECK (arm IN ('shell','naked')),  -- stamped by the hub from a hash of the work unit
  epoch       INTEGER NOT NULL,              -- model-generation epoch at start
  started_at  INTEGER NOT NULL,
  last_seen   INTEGER NOT NULL,
  revoked_at  INTEGER
) STRICT;

-- LOG -------------------------------------------------------------------------------------------
CREATE TABLE log (
  seq        INTEGER PRIMARY KEY,            -- gapless, assigned by the hub
  ts         INTEGER NOT NULL,               -- hub clock, ms
  sid        TEXT NOT NULL REFERENCES session(sid),
  kind       TEXT NOT NULL,                  -- free lowercase tag: note, break, fix, inbox.message, need.open ...
  ref        INTEGER REFERENCES log(seq),    -- the entry this one corrects, supersedes or answers
  body       TEXT,                           -- plain text; NULL only after a human-signed redaction
  body_hash  TEXT NOT NULL,                  -- the chain commits to this, so a redaction keeps the chain whole
  legible    INTEGER NOT NULL CHECK (legible IN (0,1)),
  sig        TEXT,                           -- human signature, on rulings and redactions
  prev       TEXT NOT NULL,
  hash       TEXT NOT NULL UNIQUE,           -- sha256(prev|seq|ts|sid|kind|ref|body_hash|sig)
  dedup_key  TEXT                            -- optional caller/need idempotency key (prevents duplicate storms)
) STRICT;

CREATE UNIQUE INDEX log_dedup_key ON log(dedup_key) WHERE dedup_key IS NOT NULL;
CREATE INDEX log_kind_seq ON log(kind, seq);

CREATE TRIGGER log_no_delete BEFORE DELETE ON log
BEGIN SELECT RAISE(ABORT, 'log is append-only'); END;

CREATE TRIGGER log_update_is_redaction_only BEFORE UPDATE ON log
WHEN NOT ( NEW.body IS NULL AND OLD.body IS NOT NULL
       AND NEW.seq IS OLD.seq AND NEW.ts IS OLD.ts AND NEW.sid IS OLD.sid AND NEW.kind IS OLD.kind
       AND NEW.ref IS OLD.ref AND NEW.body_hash IS OLD.body_hash AND NEW.legible IS OLD.legible
       AND NEW.sig IS OLD.sig AND NEW.prev IS OLD.prev AND NEW.hash IS OLD.hash
       AND NEW.dedup_key IS OLD.dedup_key
       AND EXISTS (SELECT 1 FROM log r WHERE r.kind = 'redaction' AND r.ref = OLD.seq AND r.sig IS NOT NULL) )
BEGIN SELECT RAISE(ABORT, 'log is append-only; only a signed redaction may null a body'); END;

-- LEASE -----------------------------------------------------------------------------------------
CREATE TABLE lease (
  resource   TEXT PRIMARY KEY,               -- free name: area:billing, person:+1555..., deploy:site, repo:path
  holder     TEXT REFERENCES session(sid),   -- NULL when free
  gen        INTEGER NOT NULL,               -- fencing token: +1 on every grant, never reused
  expires_at INTEGER NOT NULL
) STRICT;
