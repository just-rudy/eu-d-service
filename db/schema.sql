CREATE TABLE php_modules (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT NOT NULL,
    url         TEXT NOT NULL
);

CREATE TABLE subscriptions (
    id          BIGSERIAL PRIMARY KEY,
    module_id   TEXT NOT NULL,
    topic       TEXT NOT NULL,
    url         TEXT NOT NULL,
    queue_name  TEXT NOT NULL,
    active      BOOLEAN NOT NULL DEFAULT true,
    created_at  TIMESTAMP NOT NULL DEFAULT now(),
    updated_at  TIMESTAMP NOT NULL DEFAULT now(),

    UNIQUE (module_id, topic)
);