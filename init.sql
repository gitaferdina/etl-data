CREATE TABLE IF NOT EXISTS data (
    ids               VARCHAR(255) PRIMARY KEY,
    dates             DATE,
    names             VARCHAR(255),
    monthly_listeners BIGINT,
    popularity        INT,
    followers         BIGINT,
    genres            JSON,
    first_release     VARCHAR(4),
    last_release      VARCHAR(4),
    num_releases      INT,
    num_tracks        INT,
    playlists_found   TEXT,
    feat_track_ids    JSON,

    INDEX idx_dates (dates),
    INDEX idx_names (names)
);

CREATE TABLE IF NOT EXISTS data_reject (
    ids               VARCHAR(255),
    dates             DATE,
    names             VARCHAR(255),
    monthly_listeners BIGINT,
    popularity        INT,
    followers         BIGINT,
    genres            JSON,
    first_release     VARCHAR(4),
    last_release      VARCHAR(4),
    num_releases      INT,
    num_tracks        INT,
    playlists_found   TEXT,
    feat_track_ids    JSON
);