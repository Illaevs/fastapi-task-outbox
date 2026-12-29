CREATE TABLE IF NOT EXISTS task (
    id uuid PRIMARY KEY,
    client_key text NOT NULL UNIQUE,
    title text NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    event_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES task(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    sent_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(created_at) WHERE sent_at IS NULL;
