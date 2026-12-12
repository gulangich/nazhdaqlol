// Схема SQLite, миграции, генерация адресов, ящики и алиасы.
// Все обращения к БД собраны в этом файле.
// Запросы к letters и outbox добавим вместе с ingest.rs и queue.rs.

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::time::{SystemTime, UNIX_EPOCH};

// Алфавит ровно 32 символа: цифры и латиница без i, l, o, u.
//这样的 набор не путается при диктовке и даёт равномерный выбор по 5 битам.
const ALPHABET: &[u8] = b"0123456789abcdefghjkmnpqrstvwxyz";
const MIN_LEN: usize = 4;
const MAX_LEN: usize = 8;
const ATTEMPTS: usize = 10;

// Имена, которые не выдаются никому. postmaster и abuse нужны для жалоб.
const RESERVED: &[&str] = &[
    "postmaster", "abuse", "admin", "root", "hostmaster", "webmaster",
    "support", "info", "mail", "mx", "noreply", "security", "www",
];

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS users (
    id          INTEGER PRIMARY KEY,
    tg_id       INTEGER NOT NULL UNIQUE,
    tg_username TEXT,
    plan        TEXT    NOT NULL DEFAULT 'free',
    plan_until  INTEGER,
    is_blocked  INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mailboxes (
    id         INTEGER PRIMARY KEY,
    user_id    INTEGER NOT NULL REFERENCES users(id),
    local_part TEXT    NOT NULL UNIQUE,
    kind       TEXT    NOT NULL,
    is_active  INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS aliases (
    id             INTEGER PRIMARY KEY,
    mailbox_id     INTEGER NOT NULL REFERENCES mailboxes(id),
    local_part     TEXT    NOT NULL UNIQUE,
    label          TEXT    NOT NULL DEFAULT '',
    is_active      INTEGER NOT NULL DEFAULT 1,
    letters_count  INTEGER NOT NULL DEFAULT 0,
    last_letter_at INTEGER,
    created_at     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS letters (
    id              INTEGER PRIMARY KEY,
    mailbox_id      INTEGER NOT NULL REFERENCES mailboxes(id),
    alias_id        INTEGER REFERENCES aliases(id),
    dedup_key       TEXT UNIQUE,
    from_addr       TEXT    NOT NULL DEFAULT '',
    from_name       TEXT    NOT NULL DEFAULT '',
    subject         TEXT    NOT NULL DEFAULT '',
    received_at     INTEGER NOT NULL,
    size_bytes      INTEGER NOT NULL DEFAULT 0,
    html_path       TEXT,
    html_expires_at INTEGER,
    tg_message_id   INTEGER
);
CREATE INDEX IF NOT EXISTS letters_mailbox ON letters(mailbox_id);
CREATE INDEX IF NOT EXISTS letters_expire  ON letters(html_expires_at);

CREATE TABLE IF NOT EXISTS outbox (
    id           INTEGER PRIMARY KEY,
    tg_chat_id   INTEGER NOT NULL,
    payload      TEXT    NOT NULL,
    reply_markup TEXT,
    attempts     INTEGER NOT NULL DEFAULT 0,
    next_try_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS outbox_due ON outbox(next_try_at);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
";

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

// Куда доставлять письмо: владелец в Telegram и найденный адрес.
pub struct Recipient {
    pub tg_id: i64,
    pub mailbox_id: i64,
    pub alias_id: Option<i64>,
    pub local_part: String,
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn normalize(s: &str) -> String {
    s.trim().to_ascii_lowercase()
}

// Открытие БД и применение схемы. Вызывается из каждого процесса,
// WAL позволяет нескольким соединениям работать одновременно.
pub fn open(path: &str) -> Result<Connection> {
    let conn = Connection::open(path).with_context(|| format!("не удалось открыть БД {path}"))?;
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;",
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    migrate(&conn)?;
    Ok(conn)
}

fn migrate(conn: &Connection) -> Result<()> {
    conn.execute_batch(SCHEMA)?;
    conn.execute(
        "INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', '1')",
        [],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO meta (key, value) VALUES ('current_len', ?1)",
        params![MIN_LEN.to_string()],
    )?;
    Ok(())
}

// Пользователь создаётся при первом обращении к боту.
pub fn ensure_user(conn: &Connection, tg_id: i64, username: Option<&str>) -> Result<User> {
    conn.execute(
        "INSERT INTO users (tg_id, tg_username, created_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(tg_id) DO UPDATE SET tg_username = excluded.tg_username",
        params![tg_id, username, now()],
    )?;
    user_by_tg_id(conn, tg_id)?.context("пользователь не найден после вставки")
}

pub fn user_by_tg_id(conn: &Connection, tg_id: i64) -> Result<Option<User>> {
    conn.query_row(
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
    )
    .optional()
    .context("запрос пользователя")
}

// Случайный адрес. Алфавит из 32 символов, поэтому младшие 5 бит
// случайного байта дают равномерный выбор без перекоса.
fn random_local_part(len: usize) -> Result<String> {
    let mut bytes = vec![0u8; len];
    getrandom::getrandom(&mut bytes).context("не удалось получить случайные байты")?;
    Ok(bytes.iter().map(|b| ALPHABET[(b & 31) as usize] as char).collect())
}

// Выдача случайного ящика. Проверка лимита и вставка идут в одной
// транзакции. Коллизия по UNIQUE — не ошибка, просто новая попытка.
// Все попытки на текущей длине исчерпаны — длина растёт навсегда.
pub fn create_random_mailbox(conn: &mut Connection, user_id: i64) -> Result<String> {
    let tx = conn.transaction()?;

    let plan: String = tx.query_row(
        "SELECT plan FROM users WHERE id = ?1",
        params![user_id],
        |r| r.get(0),
    )?;
    if plan == "free" {
        let active: i64 = tx.query_row(
            "SELECT COUNT(*) FROM mailboxes WHERE user_id = ?1 AND is_active = 1",
            params![user_id],
            |r| r.get(0),
        )?;
        if active > 0 {
            bail!("на бесплатном тарифе может быть только один активный ящик");
        }
    }

    let mut len: usize = tx
        .query_row(
            "SELECT value FROM meta WHERE key = 'current_len'",
            [],
            |r| r.get::<_, String>(0),
        )?
        .parse()
        .unwrap_or(MIN_LEN);

    let local_part = 'search: loop {
        for _ in 0..ATTEMPTS {
            let candidate = random_local_part(len)?;
            if RESERVED.contains(&candidate.as_str()) {
                continue;
            }
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO mailboxes (user_id, local_part, kind, created_at)
                 VALUES (?1, ?2, 'random', ?3)",
                params![user_id, &candidate, now()],
            )?;
            if inserted == 1 {
                break 'search candidate;
            }
        }
        if len >= MAX_LEN {
            bail!("свободные адреса закончились");
        }
        len += 1;
        tx.execute(
            "UPDATE meta SET value = ?1 WHERE key = 'current_len'",
            params![len.to_string()],
        )?;
    };

    tx.commit()?;
    Ok(local_part)
}

// Именной ящик для премиума.
pub fn create_named_mailbox(conn: &Connection, user_id: i64, name: &str) -> Result<String> {
    let lp = normalize(name);
    if lp.len() < 3
        || !lp
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
    {
        bail!("имя ящика: латиница в нижнем регистре, цифры, точка и дефис, минимум 3 символа");
    }
    if RESERVED.contains(&lp.as_str()) {
        bail!("это имя зарезервировано");
    }
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO mailboxes (user_id, local_part, kind, created_at)
         VALUES (?1, ?2, 'named', ?3)",
        params![user_id, &lp, now()],
    )?;
    if inserted == 0 {
        bail!("адрес уже занят");
    }
    Ok(lp)
}

pub fn active_mailboxes(conn: &Connection, user_id: i64) -> Result<Vec<Mailbox>> {
    let mut stmt = conn.prepare(
        "SELECT id, local_part, kind FROM mailboxes
         WHERE user_id = ?1 AND is_active = 1 ORDER BY id",
    )?;
    let rows = stmt.query_map(params![user_id], |r| {
        Ok(Mailbox {
            id: r.get(0)?,
            local_part: r.get(1)?,
            kind: r.get(2)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

// Удаление ящика. Строки остаются в БД навсегда с is_active = 0,
// поэтому адрес никогда не будет выдан повторно.
pub fn deactivate_mailbox(conn: &Connection, mailbox_id: i64) -> Result<()> {
    conn.execute(
        "UPDATE aliases SET is_active = 0 WHERE mailbox_id = ?1",
        params![mailbox_id],
    )?;
    conn.execute(
        "UPDATE mailboxes SET is_active = 0 WHERE id = ?1",
        params![mailbox_id],
    )?;
    Ok(())
}

// Алиас вида ivan.shop. Принадлежит конкретному ящику.
pub fn add_alias(conn: &Connection, mailbox_id: i64, suffix: &str, label: &str) -> Result<String> {
    let base: String = conn
        .query_row(
            "SELECT local_part FROM mailboxes WHERE id = ?1",
            params![mailbox_id],
            |r| r.get(0),
        )
        .context("ящик не найден")?;
    let s = normalize(suffix);
    if s.is_empty()
        || s.len() > 32
        || !s
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        bail!("алиас: латиница в нижнем регистре, цифры и дефис, до 32 символов");
    }
    let lp = format!("{base}.{s}");
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO aliases (mailbox_id, local_part, label, created_at)
         VALUES (?1, ?2, ?3, ?4)",
        params![mailbox_id, &lp, label, now()],
    )?;
    if inserted == 0 {
        bail!("такой алиас уже есть");
    }
    Ok(lp)
}

pub fn list_aliases(conn: &Connection, mailbox_id: i64) -> Result<Vec<Alias>> {
    let mut stmt = conn.prepare(
        "SELECT id, local_part, label, is_active, letters_count FROM aliases
         WHERE mailbox_id = ?1 ORDER BY id",
    )?;
    let rows = stmt.query_map(params![mailbox_id], |r| {
        Ok(Alias {
            id: r.get(0)?,
            local_part: r.get(1)?,
            label: r.get(2)?,
            is_active: r.get::<_, i64>(3)? != 0,
            letters_count: r.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn set_alias_active(conn: &Connection, alias_id: i64, active: bool) -> Result<()> {
    conn.execute(
        "UPDATE aliases SET is_active = ?2 WHERE id = ?1",
        params![alias_id, active as i64],
    )?;
    Ok(())
}

// Поиск получателя по адресу из конверта. Сначала сам ящик, потом алиас.
// Выключенный ящик, выключенный алиас и заблокированный владелец
// дают None — приёмник ответит 404, и письмо будет отбито.
pub fn resolve_recipient(conn: &Connection, local_part: &str) -> Result<Option<Recipient>> {
    let lp = normalize(local_part);

    let direct = conn
        .query_row(
            "SELECT m.id, u.tg_id FROM mailboxes m
             JOIN users u ON u.id = m.user_id
             WHERE m.local_part = ?1 AND m.is_active = 1 AND u.is_blocked = 0",
            params![&lp],
            |r| {
                Ok(Recipient {
                    mailbox_id: r.get(0)?,
                    alias_id: None,
                    tg_id: r.get(1)?,
                    local_part: lp.clone(),
                })
            },
        )
        .optional()?;
    if direct.is_some() {
        return Ok(direct);
    }

    let via_alias = conn
        .query_row(
            "SELECT a.mailbox_id, a.id, u.tg_id FROM aliases a
             JOIN mailboxes m ON m.id = a.mailbox_id
             JOIN users u ON u.id = m.user_id
             WHERE a.local_part = ?1 AND a.is_active = 1
               AND m.is_active = 1 AND u.is_blocked = 0",
            params![&lp],
            |r| {
                Ok(Recipient {
                    mailbox_id: r.get(0)?,
                    alias_id: Some(r.get(1)?),
                    tg_id: r.get(2)?,
                    local_part: lp.clone(),
                })
            },
        )
        .optional()?;
    Ok(via_alias)
}
