-- Idempotent SEP-41 protocol registration. Executed by internal/db/migrations/protocols/main.go,
-- which runs the file verbatim on every migrate up and on the first data-migrate run for a protocol.
INSERT INTO protocols (id) VALUES ('SEP41') ON CONFLICT (id) DO NOTHING;
