// Приём писем от Cloudflare Worker. Слушает только localhost,
// наружу смотрит туннель. Ответ: 200 принято, 404 адреса нет,
// остальное — временная ошибка, отправитель повторит доставку.

use anyhow::Result;
use percent_encoding::percent_decode_str;
use std::io::Read;
use tiny_http::{Header, Method, Response, Server};

pub enum Verdict {
    Accepted,
    Unknown,
    Retry,
}

fn header<'a>(headers: &'a [Header], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|h| h.equiv(name))
        .map(|h| h.value().as_str())
}

pub fn serve(
    listen: &str,
    secret: &str,
    max_bytes: usize,
    handle: &dyn Fn(&str, &str, &[u8]) -> Verdict,
) -> Result<()> {
    let server = Server::http(listen)
        .map_err(|e| anyhow::anyhow!("не удалось слушать {listen}: {e}"))?;
    eprintln!("приёмник слушает {listen}");

    // Обработка последовательная: разбор письма и запись в БД занимают
    // миллисекунды, отправка в Telegram живёт в отдельном потоке.
    for mut request in server.incoming_requests() {
        let given = header(request.headers(), "X-Ingest-Secret")
            .unwrap_or("")
            .to_string();
        let from = header(request.headers(), "X-Envelope-From").unwrap_or("");
        let to = header(request.headers(), "X-Envelope-To").unwrap_or("");
        let from = percent_decode_str(from).decode_utf8_lossy().into_owned();
        let to = percent_decode_str(to).decode_utf8_lossy().into_owned();

        let status: i32 = if request.method() != &Method::Post || given != secret {
            403
        } else {
            let mut raw = Vec::new();
            let limit = max_bytes as u64 + 1;
            match request.as_reader().take(limit).read_to_end(&mut raw) {
                Err(_) => 503,
                Ok(_) if raw.len() > max_bytes => 413,
                Ok(_) if to.is_empty() => 503,
                Ok(_) => match handle(&from, &to, &raw) {
                    Verdict::Accepted => 200,
                    Verdict::Unknown => 404,
                    Verdict::Retry => 503,
                },
            }
        };

        eprintln!("приём {to} -> {status}");
        let _ = request.respond(Response::empty(status));
    }
    Ok(())
}
