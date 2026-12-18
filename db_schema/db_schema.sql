CREATE TABLE IF NOT EXISTS users (
    id SERIAL PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS user_watchlist (
    id SERIAL PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    scheme_code TEXT NOT NULL,
    scheme_name TEXT NOT NULL,
    added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(user_id, scheme_code)
);

CREATE TABLE IF NOT EXISTS user_signal_history (
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    scheme_code TEXT NOT NULL,
    last_signal TEXT,
    trend_started_on TEXT,
    last_checked TIMESTAMPTZ,
    last_nav_date TEXT,
    PRIMARY KEY (user_id, scheme_code)
);