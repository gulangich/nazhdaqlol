// Настройки приложения из config.toml. Читается при каждом запуске,
// в репозиторий не попадает — там токен и секрет.

use anyhow::{bail, Context, Result};
use serde::Deserialize;

#[derive(Deserialize)]
pub struct Gen {
    pub alphabet: String,
    pub min_len: usize,
    pub max_len: usize,
    pub attempts: usize,
    pub reserved: Vec<String>,
}

#[derive(Deserialize)]
pub struct Config {
    pub domain: String,
    pub bot_token: String,
    pub allowed_tg_ids: Vec<i64>,
    pub db_path: String,
    pub html_dir: String,
    pub html_ttl_hours: u64,
    pub listen: String,
    pub ingest_secret: String,
    pub max_message_bytes: usize,
    pub gen: Gen,
}

impl Gen {
    pub fn is_reserved(&self, s: &str) -> bool {
        self.reserved.iter().any(|r| r.eq_ignore_ascii_case(s))
    }
}

pub fn load(path: &str) -> Result<Config> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("не удалось прочитать конфиг {path}"))?;
    let cfg: Config =
        toml::from_str(&text).with_context(|| format!("ошибка разбора {path}"))?;
    validate(&cfg)?;
    Ok(cfg)
}

// Проверки, которые лучше поймать при запуске, а не при первом письме.
fn validate(cfg: &Config) -> Result<()> {
    if cfg.domain.trim().is_empty() {
        bail!("domain не задан");
    }
    if cfg.bot_token.trim().is_empty() {
        bail!("bot_token не задан");
    }
    if cfg.allowed_tg_ids.is_empty() {
        bail!("allowed_tg_ids пуст: пока сервис личный, нужен хотя бы один id");
    }
    if cfg.ingest_secret.len() < 32 {
        bail!("ingest_secret слишком короткий, минимум 32 символа");
    }
    if cfg.html_ttl_hours == 0 {
        bail!("html_ttl_hours должен быть больше нуля");
    }
    if cfg.max_message_bytes == 0 {
        bail!("max_message_bytes должен быть больше нуля");
    }
    cfg.listen
        .parse::<std::net::SocketAddr>()
        .context("listen должен быть вида 127.0.0.1:8080")?;

    // Алфавит обязан быть ровно 32 символа: генератор берёт младшие
    // 5 бит случайного байта, при другой длине выбор станет неровным.
    let a = cfg.gen.alphabet.as_bytes();
    if a.len() != 32 {
        bail!("gen.alphabet должен содержать ровно 32 символа");
    }
    if !a.iter().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()) {
        bail!("gen.alphabet: только латиница в нижнем регистре и цифры");
    }
    let mut uniq = a.to_vec();
    uniq.sort_unstable();
    uniq.dedup();
    if uniq.len() != 32 {
        bail!("gen.alphabet: символы повторяются");
    }

    if cfg.gen.min_len == 0 || cfg.gen.max_len < cfg.gen.min_len {
        bail!("gen: неверные min_len/max_len");
    }
    if cfg.gen.attempts == 0 {
        bail!("gen.attempts должен быть больше нуля");
    }
    Ok(())
}
