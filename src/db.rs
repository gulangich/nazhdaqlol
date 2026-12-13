use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use rand::Rng;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

// ─── Имена, которые не выдаются никому ───
const RESERVED: &[&str] = &[
    "postmaster", "abuse", "admin", "root", "hostmaster", "webmaster",
    "support", "info", "mail", "mx", "noreply", "security", "www",
];

// ─── Структуры данных ───
pub struct Gen {
    pub alphabet: String,
    pub min_len: usize,
    pub max_len: usize,
    pub attempts: u32,
}

pub struct User {
    pub id: i64,
    pub tg_id: i64,
    pub plan: String,
    pub is_blocked: bool,
}

pub struct Mailbox {
    pub id: i64,
    pub local_part: String,
    pub kind: String,
}

pub struct Alias {
    pub id: i64,
    pub local_part: String,
    pub label: String,
    pub is_active: bool,
    pub letters_count: i64,
}

pub fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64
}

// ─── Подключение к БД и миграции ───
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS users (
    id          INTEGER PRIMARY KEY,
    tg_id       INTEGER NOT NULL UNIQUE,
    tg_username TEXT,
    plan        TEXT NOT NULL DEFAULT 'free',
    plan_until  INTEGER,
    is_blocked  INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mailboxes (
    id         INTEGER PRIMARY KEY,
    user_id    INTEGER NOT NULL REFERENCES users(id),
    local_part TEXT NOT NULL UNIQUE,
    kind       TEXT NOT NULL,
    is_active  INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mailboxes_user ON mailboxes(user_id);

CREATE TABLE IF NOT EXISTS aliases (
    id             INTEGER PRIMARY KEY,
    mailbox_id     INTEGER NOT NULL REFERENCES mailboxes(id),
    local_part     TEXT NOT NULL UNIQUE,
    label          TEXT NOT NULL DEFAULT '',
    is_active      INTEGER NOT NULL DEFAULT 1,
    letters_count  INTEGER NOT NULL DEFAULT 0,
    last_letter_at INTEGER,
    created_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_aliases_box ON aliases(mailbox_id);

CREATE TABLE IF NOT EXISTS letters (
    id              INTEGER PRIMARY KEY,
    mailbox_id      INTEGER NOT NULL REFERENCES mailboxes(id),
    alias_id        INTEGER,
    from_addr       TEXT NOT NULL DEFAULT '',
    from_name       TEXT NOT NULL DEFAULT '',
    subject         TEXT NOT NULL DEFAULT '',
    received_at     INTEGER NOT NULL,
    size_bytes      INTEGER NOT NULL DEFAULT 0,
    html_path       TEXT,
    html_expires_at INTEGER,
    tg_message_id   INTEGER
);
CREATE INDEX IF NOT EXISTS idx_letters_box ON letters(mailbox_id);
CREATE INDEX IF NOT EXISTS idx_letters_ttl ON letters(html_expires_at);

CREATE TABLE IF NOT EXISTS outbox (
    id           INTEGER PRIMARY KEY,
    tg_chat_id   INTEGER NOT NULL,
    payload      TEXT NOT NULL,
    reply_markup TEXT,
    attempts     INTEGER NOT NULL DEFAULT 0,
    next_try_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_outbox_due ON outbox(next_try_at);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
";

pub fn open(path: &str) -> Result<Connection> {
    let conn = Connection::open(path).with_context(|| format!("не удалось открыть БД {path}"))?;
    let _: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.execute_batch(SCHEMA)?;
    if get_meta(&conn, "schema_version")?.is_none() {
        set_meta(&conn, "schema_version", "1")?;
    }
    Ok(conn)
}

// ─── Служебные значения (версия схемы, текущая длина адреса) ───
pub fn get_meta(conn: &Connection, key: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row("SELECT value FROM meta WHERE key = ?1", params![key], |r| r.get(0))
        .optional()?)
}

pub fn set_meta(conn: &Connection, key: &str, value: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )?;
    Ok(())
}

// ─── Пользователи ───
pub fn get_or_create_user(conn: &Connection, tg_id: i64, username: Option<&str>) -> Result<User> {
    conn.execute(
        "INSERT INTO users(tg_id, tg_username, created_at) VALUES(?1, ?2, ?3)
         ON CONFLICT(tg_id) DO UPDATE SET tg_username = excluded.tg_username",
        params![tg_id, username, now()],
    )?;
    Ok(conn.query_row(
        "SELECT id, tg_id, plan, is_blocked FROM users WHERE tg_id = ?1",
        params![tg_id],
        |r| {
            Ok(User {
                id: r.get(0)?,
                tg_id: r.get(1)?,
                plan: r.get(2)?,
                is_blocked: r.get::<_, i64>(3)? != 0,
            })
        },
    )?)
}

// ─── Проверки имени и занятости адреса ───
fn valid_name(s: &str, min: usize) -> bool {
    s.len() >= min && s.len() <= 32 && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

fn address_taken(conn: &Connection, local: &str) -> Result<bool> {
    let n: i64 = conn.query_row(
        "SELECT (SELECT COUNT(*) FROM mailboxes WHERE local_part = ?1)
              + (SELECT COUNT(*) FROM aliases   WHERE local_part = ?1)",
        params![local],
        |r| r.get(0),
    )?;
    Ok(n > 0)
}

// ─── Ящики: создание случайного адреса с ростом длины ───
pub fn create_random_mailbox(conn: &mut Connection, user_id: i64, gen: &Gen) -> Result<String> {
    let chars: Vec<char> = gen.alphabet.chars().collect();
    if chars.len() < 2 || gen.min_len < 1 || gen.max_len < gen.min_len {
        bail!("некорректные настройки генерации");
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut rng = rand::thread_rng();
    let mut len = get_meta(&tx, "current_len")?
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(gen.min_len)
        .max(gen.min_len);

    while len <= gen.max_len {
        for _ in 0..gen.attempts {
            let candidate: String = (0..len).map(|_| chars[rng.gen_range(0..chars.len())]).collect();
            if RESERVED.contains(&candidate.as_str()) || address_taken(&tx, &candidate)? {
                continue;
            }
            tx.execute(
                "INSERT INTO mailboxes(user_id, local_part, kind, is_active, created_at)
                 VALUES(?1, ?2, 'random', 1, ?3)",
                params![user_id, candidate, now()],
            )?;
            set_meta(&tx, "current_len", &len.to_string())?;
            tx.commit()?;
            return Ok(candidate);
        }
        len += 1;
    }
    bail!("свободные адреса закончились")
}

// ─── Ящики: именной (премиум), список активных, безвозвратное отключение ───
pub fn create_named_mailbox(conn: &mut Connection, user_id: i64, name: &str) -> Result<String> {
    let name = name.trim().to_ascii_lowercase();
    if !valid_name(&name, 3) {
        bail!("имя: 3–32 символа, только строчные латинские буквы и цифры");
    }
    if RESERVED.contains(&name.as_str()) {
        bail!("это имя зарезервировано");
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if address_taken(&tx, &name)? {
        bail!("имя занято");
    }
    tx.execute(
        "INSERT INTO mailboxes(user_id, local_part, kind, is_active, created_at)
         VALUES(?1, ?2, 'named', 1, ?3)",
        params![user_id, name, now()],
    )?;
    tx.commit()?;
    Ok(name)
}

pub fn active_mailboxes(conn: &Connection, user_id: i64) -> Result<Vec<Mailbox>> {
    let mut st = conn.prepare(
        "SELECT id, local_part, kind FROM mailboxes
         WHERE user_id = ?1 AND is_active = 1 ORDER BY id",
    )?;
    let rows = st.query_map(params![user_id], |r| {
        Ok(Mailbox { id: r.get(0)?, local_part: r.get(1)?, kind: r.get(2)? })
    })?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

// Строка остаётся в БД навсегда — адрес никогда не выдаётся повторно
pub fn deactivate_mailbox(conn: &Connection, mailbox_id: i64, user_id: i64) -> Result<bool> {
    let n = conn.execute(
        "UPDATE mailboxes SET is_active = 0 WHERE id = ?1 AND user_id = ?2 AND is_active = 1",
        params![mailbox_id, user_id],
    )?;
    if n > 0 {
        conn.execute("UPDATE aliases SET is_active = 0 WHERE mailbox_id = ?1", params![mailbox_id])?;
    }
    Ok(n > 0)
}

// ─── Алиасы: вид <ящик>.<метка>, создание, список, включение/выключение ───
pub fn create_alias(conn: &mut Connection, mailbox_id: i64, tag: &str, label: &str) -> Result<String> {
    let tag = tag.trim().to_ascii_lowercase();
    if !valid_name(&tag, 1) {
        bail!("метка: 1–32 символа, только строчные латинские буквы и цифры");
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let base: String = tx.query_row(
        "SELECT local_part FROM mailboxes WHERE id = ?1 AND is_active = 1",
        params![mailbox_id],
        |r| r.get(0),
    )?;
    let local = format!("{base}.{tag}");
    if address_taken(&tx, &local)? {
        bail!("такой алиас уже есть");
    }
    tx.execute(
        "INSERT INTO aliases(mailbox_id, local_part, label, is_active, created_at)
         VALUES(?1, ?2, ?3, 1, ?4)",
        params![mailbox_id, local, label, now()],
    )?;
    tx.commit()?;
    Ok(local)
}

pub fn list_aliases(conn: &Connection, mailbox_id: i64) -> Result<Vec<Alias>> {
    let mut st = conn.prepare(
        "SELECT id, local_part, label, is_active, letters_count FROM aliases
         WHERE mailbox_id = ?1 ORDER BY id",
    )?;
    let rows = st.query_map(params![mailbox_id], |r| {
        Ok(Alias {
            id: r.get(0)?,
            local_part: r.get(1)?,
            label: r.get(2)?,
            is_active: r.get::<_, i64>(3)? != 0,
            letters_count: r.get(4)?,
        })
    })?;
    Ok(rows.collect::<std::result::Result<_, _>>()?)
}

pub fn set_alias_active(conn: &Connection, alias_id: i64, mailbox_id: i64, active: bool) -> Result<bool> {
    let n = conn.execute(
        "UPDATE aliases SET is_active = ?1 WHERE id = ?2 AND mailbox_id = ?3",
        params![active as i64, alias_id, mailbox_id],
    )?;
    Ok(n > 0)
}
