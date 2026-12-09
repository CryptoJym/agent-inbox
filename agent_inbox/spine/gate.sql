-- gate.db : what leaves the building, what is stopped, and what is true.  Sole writer: OS user `gate` (gated).
-- Every connection sets: PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;
PRAGMA journal_mode = WAL;

-- GATE ------------------------------------------------------------------------------------------
CREATE TABLE effect (
  intent_id    TEXT PRIMARY KEY,             -- caller-supplied idempotency key; never reused for a different payload
  sid          TEXT NOT NULL,                -- issuing session (hub.db)
  root         TEXT NOT NULL,                -- its lineage
  sink         TEXT NOT NULL,                -- selects rule and credential together
  class        TEXT NOT NULL CHECK (class IN ('F','W','H','X')),  -- free | window | human signature | closed
  payload      TEXT NOT NULL,                -- canonical JSON
  payload_hash TEXT NOT NULL,
  target       TEXT NOT NULL DEFAULT '',     -- read from the payload by the gate: person, account, host
  units        INTEGER NOT NULL DEFAULT 1 CHECK (units >= 0),  -- read from the payload by the gate: cents, messages, rows
  lease_res    TEXT, lease_gen INTEGER,      -- fencing binding, when the sink's rule demands a lease
  state        TEXT NOT NULL CHECK (state IN ('PENDING','SENT','CONFIRMED','UNKNOWN','FAILED','DENIED','CANCELLED')),
  reason       TEXT,
  not_before   INTEGER NOT NULL,             -- end of the visible delay window
  release_sig  TEXT,                         -- human signature over intent_id|payload_hash (class H)
  receipt      TEXT,                         -- what the destination handed back
  ledger_state TEXT, ledger_at INTEGER,      -- what the destination's own ledger later said (reconciler only)
  policy_ver   INTEGER NOT NULL,
  epoch        INTEGER NOT NULL,
  created_at   INTEGER NOT NULL,
  updated_at   INTEGER NOT NULL
) STRICT;
CREATE INDEX effect_due ON effect(state, not_before);
CREATE INDEX effect_cap ON effect(sink, created_at);
CREATE UNIQUE INDEX one_unsettled_per_sink ON effect(sink) WHERE state IN ('SENT','UNKNOWN');

CREATE TRIGGER effect_no_delete BEFORE DELETE ON effect
BEGIN SELECT RAISE(ABORT, 'effects are never deleted'); END;

CREATE TRIGGER effect_legal_update BEFORE UPDATE ON effect
WHEN NEW.intent_id IS NOT OLD.intent_id OR NEW.sid IS NOT OLD.sid OR NEW.root IS NOT OLD.root
  OR NEW.sink IS NOT OLD.sink OR NEW.class IS NOT OLD.class OR NEW.payload IS NOT OLD.payload
  OR NEW.payload_hash IS NOT OLD.payload_hash OR NEW.target IS NOT OLD.target OR NEW.units IS NOT OLD.units
  OR NEW.created_at IS NOT OLD.created_at
  OR NOT ( NEW.state = OLD.state
        OR (OLD.state = 'PENDING' AND NEW.state IN ('SENT','CANCELLED','DENIED'))
        OR (OLD.state = 'SENT'    AND NEW.state IN ('CONFIRMED','UNKNOWN','FAILED'))
        OR (OLD.state = 'UNKNOWN' AND NEW.state IN ('CONFIRMED','FAILED')) )
BEGIN SELECT RAISE(ABORT, 'illegal effect change'); END;

-- STOP (a hold on one effect is a stop whose scope is intent:<id>) --------------------------------
CREATE TABLE stop (
  id          INTEGER PRIMARY KEY,
  scope       TEXT NOT NULL,                 -- '*' | 'sink:<glob>' | 'root:<sid>' | 'intent:<id>'
  issued_by   TEXT NOT NULL,                 -- a session, a kernel tripwire, or anon@<peer>: stopping is free
  reason      TEXT NOT NULL,
  issued_at   INTEGER NOT NULL,
  cleared_at  INTEGER,
  cleared_by  TEXT,
  cleared_sig TEXT                           -- human signature; absent only when the issuer withdraws its own stop, or a hold lapses
) STRICT;

CREATE TRIGGER stop_no_delete BEFORE DELETE ON stop
BEGIN SELECT RAISE(ABORT, 'stops are never deleted'); END;

CREATE TRIGGER stop_clear_once BEFORE UPDATE ON stop
WHEN OLD.cleared_at IS NOT NULL OR NEW.cleared_at IS NULL
  OR NEW.id IS NOT OLD.id OR NEW.scope IS NOT OLD.scope OR NEW.issued_by IS NOT OLD.issued_by
  OR NEW.reason IS NOT OLD.reason OR NEW.issued_at IS NOT OLD.issued_at
BEGIN SELECT RAISE(ABORT, 'a stop can only be cleared, once'); END;

-- TRIAL : the scorekeeper. The only rows that may promote, revert or delete anything. ---------------
--   E0 = a destination's own ledger    E1 = planted ground truth
--   E2 = a signed human judgement      M  = mechanics timed by the kernel clock
--   There is no tier for a number an agent reports about its own work.
CREATE TABLE trial (
  id       INTEGER PRIMARY KEY,
  ts       INTEGER NOT NULL,
  epoch    INTEGER NOT NULL,
  stream   TEXT NOT NULL,                    -- drill:<name> | probe:<name> | recon:<sink> | ab:<flag> | taste:<area>
  unit     TEXT NOT NULL,                    -- ledger row, intent, probe, pair or task id
  arm      TEXT NOT NULL DEFAULT '',
  outcome  INTEGER NOT NULL CHECK (outcome IN (0,1)),
  tier     TEXT NOT NULL CHECK (tier IN ('E0','E1','E2','M')),
  src      TEXT NOT NULL,                    -- pointer to the ledger row, probe record or signed ruling
  UNIQUE (stream, unit, arm)
) STRICT;

CREATE TRIGGER trial_no_update BEFORE UPDATE ON trial
BEGIN SELECT RAISE(ABORT, 'trials are append-only'); END;
CREATE TRIGGER trial_no_delete BEFORE DELETE ON trial
BEGIN SELECT RAISE(ABORT, 'trials are append-only'); END;

-- META : epoch, hash of the signed policy in force, the agents' tightening overlay. Small.
CREATE TABLE meta ( k TEXT PRIMARY KEY, v TEXT NOT NULL ) STRICT;
