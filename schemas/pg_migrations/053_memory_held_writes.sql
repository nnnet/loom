-- A memory write held for a later admission: a `memory.set` or `memory.update_by_id`
-- whose embedder was unreachable, or a `memory.set` whose admission check reached the
-- admission deadline.
-- Not a revision and owes no delivery, so no publisher sends it
-- (docs/architecture/storage-authority.md#held-writes).
CREATE TABLE IF NOT EXISTS loom.memory_held_writes (
    org text COLLATE "C" NOT NULL,
    held_id uuid NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL,
    session_id text COLLATE "C" NOT NULL,
    memory_key text COLLATE "C" NOT NULL,
    -- memory.set or memory.update_by_id, and its validated input: the content, cleared
    -- to '{}' once a verdict is recorded. `json`, so the value reads back as the same
    -- Python value (`jsonb` would read 1e16 back as an integer).
    operation text NOT NULL,
    request json NOT NULL,
    -- The writer's claims as the token carried them (no secret), which the admission
    -- checks again, and the actor and source class the commit stamps.
    principal jsonb NOT NULL,
    actor text NOT NULL,
    source_class text NOT NULL,
    content_sha256 text NOT NULL,
    -- The `seq` and `memory_id` of the key's head when the write was held (0 and NULL
    -- for none); a user erasure that reaches that memory deletes the held write.
    base_seq bigint NOT NULL,
    memory_id uuid,
    reason text NOT NULL,
    held_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- held, then admitted, merged, refused or superseded; `revision` names what the
    -- admission committed or merged into.
    verdict text NOT NULL DEFAULT 'held',
    verdict_at timestamptz,
    revision jsonb,
    detail text NOT NULL DEFAULT '',
    PRIMARY KEY (org, held_id)
);
-- A key's held writes under a user and session, any agent's, in the order they were
-- held, which memory.get and a delete read.
CREATE INDEX IF NOT EXISTS memory_held_writes_by_key
    ON loom.memory_held_writes (org, namespace, memory_key, user_id, session_id, held_at)
    WHERE verdict = 'held';
-- A namespace's rows, decided ones too, for its erasure, the residue census and the
-- in-use check.
CREATE INDEX IF NOT EXISTS memory_held_writes_by_namespace
    ON loom.memory_held_writes (org, namespace);
-- A user erasure's rows across the org's namespaces, by user and by the memories it
-- reaches.
CREATE INDEX IF NOT EXISTS memory_held_writes_by_user
    ON loom.memory_held_writes (org, user_id);
CREATE INDEX IF NOT EXISTS memory_held_writes_by_memory
    ON loom.memory_held_writes (org, memory_id);
