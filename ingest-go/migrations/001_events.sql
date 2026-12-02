-- 001: events table (written by ingest, read by agent).

CREATE TABLE events (
    event_id           uuid PRIMARY KEY,
    event_time         timestamptz NOT NULL,
    event_type         text NOT NULL CONSTRAINT events_event_type_check CHECK (event_type IN (
                           'login_success',
                           'login_failure',
                           'file_access',
                           'logout',
                           'privilege_change',
                           'network_connection'
                       )),
    user_name          text NOT NULL CONSTRAINT events_user_name_nonempty CHECK (btrim(user_name) <> ''),
    src_ip             inet NOT NULL,
    dst_ip             inet,
    country            text NOT NULL CONSTRAINT events_country_format CHECK (country ~ '^[A-Z]{2}$'),
    details            jsonb NOT NULL DEFAULT '{}' CONSTRAINT events_details_is_object CHECK (jsonb_typeof(details) = 'object'),
    kafka_partition    int NOT NULL,
    kafka_offset       bigint NOT NULL,
    ingested_at        timestamptz NOT NULL DEFAULT now(),
    triage_status      text NOT NULL DEFAULT 'pending' CONSTRAINT events_triage_status_check CHECK (triage_status IN ('pending', 'enqueued')),
    triage_enqueued_at timestamptz,
    CONSTRAINT events_enqueued_consistent CHECK (
        (triage_status = 'enqueued') = (triage_enqueued_at IS NOT NULL)
    )
);

CREATE INDEX events_user_time_idx ON events (user_name, event_time);
