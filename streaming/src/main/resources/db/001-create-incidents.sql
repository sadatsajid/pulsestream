CREATE TABLE incidents (
    service TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL CHECK (window_end > window_start),
    error_count BIGINT NOT NULL CHECK (error_count > 0),
    PRIMARY KEY (service, window_start)
);
