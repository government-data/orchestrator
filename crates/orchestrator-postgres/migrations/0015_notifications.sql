-- The orchestrator's notifications in the platform's bell (core decision
-- 0113): what the core was last told of each key, so that a round sends
-- only what changed.
CREATE TABLE notifications_sent (
    key TEXT PRIMARY KEY CHECK (length(key) BETWEEN 1 AND 200),
    digest TEXT NOT NULL,
    -- The finished state it described, when it describes one.
    version TEXT,
    -- Removed from the bell once nothing wants it; else left to the
    -- core's retention.
    removable BOOLEAN NOT NULL DEFAULT false,
    sent_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- What a schedule's fires did not do, noted by the scheduler: fires
-- skipped by a maintenance window or by the missed-fire policy, and a
-- schedule stopped because its next fire could not be computed.
CREATE TABLE schedule_notes (
    id BIGSERIAL PRIMARY KEY,
    schedule_id UUID NOT NULL REFERENCES schedules (id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('window', 'missed', 'stopped')),
    fires INTEGER NOT NULL DEFAULT 0 CHECK (fires >= 0),
    window_id UUID,
    first_fire TIMESTAMPTZ,
    last_fire TIMESTAMPTZ,
    detail TEXT CHECK (length(detail) <= 500),
    noted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX schedule_notes_noted_idx ON schedule_notes (noted_at);

-- The runs of the last days, by when they were queued.
CREATE INDEX runs_queued_at_idx ON runs (queued_at);
