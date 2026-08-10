-- ============================================================================
-- ACID data layer schema for the payment platform (PostgreSQL 16).
--
-- PARTITIONING / SHARDING STRATEGY
-- --------------------------------
-- The database is SHARDED by account_id / owner_id so a single payment's hot rows
-- co-locate on one shard (minimizing distributed transactions). Within a shard:
--
--   * RANGE-partition by created_at  : transactions, ledger, outbox, sagas
--     -> rolling monthly partitions (attach new month, detach old for archive).
--   * HASH-partition by account_id   : accounts, distributed_locks
--     -> 8 hash buckets for balanced distribution across a shard's storage.
--
-- The data-access layer routes each write to the shard that owns the account_id.
-- Example partition DDL (run monthly / at provisioning):
--
--   CREATE TABLE transactions_2026m08 PARTITION OF transactions
--     FOR VALUES FROM ('2026-08-01') TO ('2026-09-01');
--   CREATE TABLE ledger_2026m08 PARTITION OF ledger
--     FOR VALUES FROM ('2026-08-01') TO ('2026-09-01');
--   CREATE TABLE accounts_p0 PARTITION OF accounts FOR VALUES WITH (MODULUS 8, REMAINDER 0);
--   -- ... accounts_p1 .. accounts_p7
--   CREATE TABLE distributed_locks_p0 PARTITION OF distributed_locks
--     FOR VALUES WITH (MODULUS 8, REMAINDER 0);
--   -- ... distributed_locks_p1 .. distributed_locks_p7
-- ============================================================================

BEGIN;

-- ---------------------------------------------------------------------------
-- 1) ACCOUNTS — balance + optimistic-lock version
-- ---------------------------------------------------------------------------
CREATE TABLE accounts (
    id          BIGINT       NOT NULL,               -- internal account id (shard key)
    owner_id    BIGINT       NOT NULL,               -- owning user / merchant
    balance     NUMERIC(19,4) NOT NULL DEFAULT 0 CHECK (balance >= 0),
    currency    CHAR(3)      NOT NULL,
    version     BIGINT       NOT NULL DEFAULT 1,     -- optimistic concurrency
    status      VARCHAR(16)  NOT NULL DEFAULT 'ACTIVE', -- ACTIVE|FROZEN|CLOSED
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (id, currency)
) PARTITION BY HASH (id);
CREATE INDEX idx_accounts_owner ON accounts (owner_id);

-- ---------------------------------------------------------------------------
-- 2) TRANSACTIONS — authoritative intent, keyed by idempotency key
-- ---------------------------------------------------------------------------
CREATE TABLE transactions (
    id              UUID         NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,           -- client dedupe key
    account_id      BIGINT       NOT NULL,
    amount          NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency        CHAR(3)      NOT NULL,
    direction       VARCHAR(8)   NOT NULL CHECK (direction IN ('debit','credit')),
    status          VARCHAR(16)  NOT NULL,           -- PENDING|AUTHORIZED|SETTLED|FAILED|REVERSED
    priority        SMALLINT     NOT NULL DEFAULT 1, -- 0=CRITICAL,1=HIGH,2=NORMAL,3=LOW
    saga_id         UUID,                            -- FK to sagas.id when orchestrated
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at),
    -- hard idempotency guarantee at the API layer:
    CONSTRAINT uq_tx_idem UNIQUE (idempotency_key)
) PARTITION BY RANGE (created_at);
CREATE INDEX idx_tx_account_time  ON transactions (account_id, created_at DESC);
CREATE INDEX idx_tx_status_prio   ON transactions (status, priority, created_at);
CREATE INDEX idx_tx_saga          ON transactions (saga_id);

-- ---------------------------------------------------------------------------
-- 3) LEDGER — double-entry bookkeeping (every transaction produces >= 2 rows)
-- ---------------------------------------------------------------------------
CREATE TABLE ledger (
    id             UUID         NOT NULL,
    transaction_id UUID         NOT NULL REFERENCES transactions (id),
    account_id     BIGINT       NOT NULL,
    entry_type     VARCHAR(8)   NOT NULL CHECK (entry_type IN ('debit','credit')),
    amount         NUMERIC(19,4) NOT NULL CHECK (amount >= 0),
    balance_after  NUMERIC(19,4) NOT NULL,           -- running balance after this entry
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
CREATE INDEX idx_ledger_txn        ON ledger (transaction_id);
CREATE INDEX idx_ledger_account_ts ON ledger (account_id, created_at DESC);

-- ---------------------------------------------------------------------------
-- 4) OUTBOX — reliable async events, written in the SAME txn as the state change
-- ---------------------------------------------------------------------------
CREATE TABLE outbox (
    id           UUID         NOT NULL,
    aggregate_id VARCHAR(64)  NOT NULL,
    event_type   VARCHAR(64)  NOT NULL,
    payload      JSONB        NOT NULL,
    status       VARCHAR(16)  NOT NULL DEFAULT 'pending', -- pending|published|failed
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
CREATE INDEX idx_outbox_status ON outbox (status, created_at);
CREATE INDEX idx_outbox_agg    ON outbox (aggregate_id);

-- ---------------------------------------------------------------------------
-- 5) SAGAS — orchestrator state machine
-- ---------------------------------------------------------------------------
CREATE TABLE sagas (
    id           UUID         NOT NULL,
    saga_type    VARCHAR(64)  NOT NULL,
    current_step SMALLINT     NOT NULL DEFAULT 0,
    status       VARCHAR(16)  NOT NULL,   -- pending|running|completed|compensating|failed
    context      JSONB,                   -- workflow context (step inputs/results)
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
CREATE INDEX idx_sagas_status ON sagas (status, updated_at);

-- ---------------------------------------------------------------------------
-- 6) DISTRIBUTED_LOCKS — audit trail of fencing-token leases (double-spend guard)
-- ---------------------------------------------------------------------------
CREATE TABLE distributed_locks (
    id            UUID         NOT NULL,
    lock_key      VARCHAR(255) NOT NULL,           -- e.g. lock:pay:{user}:{txn}
    owner_token   VARCHAR(64)  NOT NULL,           -- worker that holds the lease
    fencing_token BIGINT       NOT NULL,           -- from the Redis INCR counter
    acquired_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    expires_at    TIMESTAMPTZ  NOT NULL,
    released_at   TIMESTAMPTZ,
    PRIMARY KEY (id),
    CONSTRAINT uq_lock_key UNIQUE (lock_key)       -- one live lease per key
) PARTITION BY HASH (lock_key);
CREATE INDEX idx_locks_fencing ON distributed_locks (fencing_token);

COMMIT;

-- ============================================================================
-- THE HARD BACKSTOP — atomic balance check-and-deduct
-- ============================================================================
-- Called inside a saga step AFTER acquiring the fencing-token lock. The atomic
-- conditional UPDATE is race-free even if the distributed lock were bypassed or
-- stale: the single shard owning the account serialises concurrent updates, so a
-- second concurrent debit for insufficient funds affects 0 rows. This is what makes
-- double-spending impossible at the data layer.
--
--   UPDATE accounts
--      SET balance   = balance - :amount,
--          version   = version + 1,
--          updated_at = now()
--    WHERE id       = :account_id
--      AND currency = :currency
--      AND balance  >= :amount;          -- <-- the guarantee lives in this predicate
--
-- The corresponding credit entry is a non-conditional UPDATE on the destination
-- account. Both must be wrapped in the same DB transaction on the shard, with the
-- double-entry ledger rows written in that same transaction.
-- ============================================================================
