-- Folders and flows a module keeps (quality decision 0118): a process per
-- source and a task per table. The module declares the whole set by key; the
-- orchestrator makes, renames, moves and retires them. NULL owner: a
-- person's, as before.
ALTER TABLE folders ADD COLUMN owner TEXT CHECK (length(owner) BETWEEN 1 AND 64);
ALTER TABLE folders ADD COLUMN owner_key TEXT CHECK (length(owner_key) BETWEEN 1 AND 200);
CREATE UNIQUE INDEX folders_owner_key_idx ON folders (owner, owner_key) WHERE owner IS NOT NULL;

ALTER TABLE flows ADD COLUMN owner TEXT CHECK (length(owner) BETWEEN 1 AND 64);
ALTER TABLE flows ADD COLUMN owner_key TEXT CHECK (length(owner_key) BETWEEN 1 AND 200);
-- The keys of the module's flows whose runs of the day this one waits for
-- (shown, not enforced: the module holds its fires).
ALTER TABLE flows ADD COLUMN waits_for TEXT[] NOT NULL DEFAULT '{}';
CREATE UNIQUE INDEX flows_owner_key_idx ON flows (owner, owner_key) WHERE owner IS NOT NULL;

-- What a chain's module says it is about (a dataset, a cut): shown with its
-- runs and filtered on, never read by the orchestrator.
ALTER TABLE chains ADD COLUMN labels JSONB NOT NULL DEFAULT '{}'
    CHECK (jsonb_typeof(labels) = 'object');
CREATE INDEX chains_labels_idx ON chains USING gin (labels);
