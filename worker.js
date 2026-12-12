// Приём писем для Cloudflare Email Routing.
// Вся логика на сервере, здесь только пересылка сырого письма.
// Переменные задаются в Settings → Variables and Secrets:
//   INGEST_URL    — адрес приёмника, например https://ingest.example.com/ingest
//   INGEST_SECRET — общий секрет, совпадает с конфигом на сервере

export default {
  async email(message, env, ctx) {
    // Поток письма одноразовый, читаем его целиком один раз
    const raw = await new Response(message.raw).arrayBuffer();

    // Отправляем письмо на сервер. Адреса конверта кодируем, чтобы
    // заголовки остались ASCII. Если сервер недоступен, fetch сам
    // бросит исключение: Cloudflare вернёт отправителю временную
    // ошибку, и тот повторит доставку позже.
    const response = await fetch(env.INGEST_URL, {
      method: "POST",
      headers: {
        "Content-Type": "message/rfc822",
        "X-Ingest-Secret": env.INGEST_SECRET,
        "X-Envelope-From": encodeURIComponent(message.from),
        "X-Envelope-To": encodeURIComponent(message.to),
      },
      body: raw,
    });

    console.log("ingest", message.to, response.status);

    // 404 — такого адреса нет, отбиваем постоянной ошибкой.
    // Любой другой неуспех — временная ошибка, пусть повторят.
    if (response.status === 404) {
      message.setReject("No such mailbox");
      return;
    }
    if (!response.ok) {
      throw new Error("ingest failed: " + response.status);
    }
  },
};
