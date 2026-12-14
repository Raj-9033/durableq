-- Index for the public /stats endpoint's "retries in the last hour" count.
CREATE INDEX job_events_retry_at_idx ON job_events (at) WHERE type = 'retry_scheduled';
