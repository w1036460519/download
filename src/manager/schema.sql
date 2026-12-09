CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY,
    app_id TEXT NOT NULL,
    protocol INTEGER NOT NULL,
    task_id TEXT NOT NULL,
    magnet_url TEXT,
    torrent_path TEXT,
    name TEXT NOT NULL,
    sandbox_save_path TEXT NOT NULL,
    wrapper_path TEXT,
    status TEXT NOT NULL,
    total_size INTEGER,
    total_done INTEGER NOT NULL,
    supports_range INTEGER NOT NULL,
    download_rate_history TEXT NOT NULL,
    upload_rate_history TEXT NOT NULL,
    max_download_rate REAL NOT NULL,
    max_upload_rate REAL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    completed_at INTEGER NOT NULL,
    last_error TEXT NOT NULL,
    delete_files INTEGER NOT NULL,
    UNIQUE (app_id, protocol, task_id)
);
CREATE TABLE IF NOT EXISTS task_files (
    task_id INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    relative_path TEXT NOT NULL,
    size INTEGER,
    selected INTEGER NOT NULL,
    segments TEXT,
    PRIMARY KEY (task_id, file_index)
);
CREATE TABLE IF NOT EXISTS task_extents (
    task_id INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    format_version INTEGER NOT NULL,
    http_effective_url TEXT,
    http_etag BLOB,
    http_content_length INTEGER,
    bt_resume_blob BLOB,
    btih TEXT,
    updated_at INTEGER NOT NULL
);
