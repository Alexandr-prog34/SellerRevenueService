# SellerRevenueService

## Задача

Продавцу на маркетплейсе нужен отчёт, чтобы понять, сколько он выручил за выбранный период с учётом возвратов. SellerRevenueService принимает события покупок и возвратов по HTTP и формирует отчёт по запросу.

### Что нужно для запроса

- Идентификатор продавца.
- Начальная и конечная даты периода. Можно выбрать от 1 до 31 дня по UTC. Начальная дата входит в период, конечная исключается.

### Что получит пользователь

- Общую сумму покупок.
- Общую сумму возвратов.
- Чистую выручку — разницу между суммой покупок и суммой возвратов.

Например, если покупатели оплатили заказы на 4 500 ₽, а продавец вернул им 1 000 ₽, чистая выручка составит **3 500 ₽**. API передаёт денежные суммы в копейках. Если за выбранный период событий нет, все суммы в отчёте равны нулю.

## Как работает сервис

1. `EventsController` проверяет входящее событие. Kafka Producer публикует его в `seller-revenue.events.v1` с `sellerId` в качестве ключа партиционирования. API возвращает `202 Accepted` после подтверждения публикации брокером. Обновление выручки выполняется асинхронно.
2. `RevenueConsumer` собирает события в пакеты. `RevenueBatchService` сохраняет новые `eventId` и обновляет дневные суммы в одной транзакции PostgreSQL. Повтор события с тем же `eventId` оставляет суммы прежними. Возврат учитывается в день, когда он произошёл.
3. После записи сервис удаляет затронутые ключи Redis, если кеш доступен, и подтверждает позицию чтения в Kafka.
4. REST и gRPC используют общий сервис отчётов. Для повторных запросов за один день он кеширует результат в Redis до 30 секунд. При недоступности кеша отчёт формируется из PostgreSQL.

![Архитектура SellerRevenueService](docs/diagrams/architecture.svg)

[Все диаграммы проекта, исходники PlantUML, SVG и PNG](docs/README.md)

## Технические данные

- C# и .NET 10, REST на ASP.NET Core MVC, Swagger UI и gRPC. [Контракт отчёта](src/Presentation/Protos/report.proto)
- Producer и Consumer Confluent.Kafka работают внутри одного приложения. PostgreSQL хранит дневные суммы, Redis кеширует отчёты, ZooKeeper используется локальным брокером Kafka.
- Docker и Docker Compose для сборки и запуска. Модульные тесты на xUnit и интеграционные тесты с PostgreSQL через Testcontainers.

```text
SellerRevenueService/
├── src/
│   ├── Application/
│   ├── Domain/
│   ├── Infrastructure/
│   │   └── Kafka/
│   │       ├── Configuration/
│   │       ├── Consumer/
│   │       ├── Producer/
│   │       └── Serialization/
│   └── Presentation/
├── tests/
├── scripts/
├── SellerRevenueService.sln
├── Dockerfile
└── docker-compose.yml
```

## Сборка и запуск

В Rider откройте [SellerRevenueService.sln](SellerRevenueService.sln). Для сборки нужен .NET 10 SDK. Запуск через Compose и интеграционные тесты требуют работающий Docker.

```bash
dotnet build SellerRevenueService.sln
dotnet test SellerRevenueService.sln
```

Поднимите сервис и запустите демо на свежем окружении с пустым топиком Kafka.

```bash
docker compose up -d --build --wait
bash scripts/demo.sh
```

Демо отправляет по HTTP две покупки, возврат и повтор первой покупки. Оно проверяет `202` для каждого запроса, ждёт подтверждения четвёртого сообщения в Kafka и сверяет итог продавца `100` — **350 000 копеек** чистой выручки. Для повторного прогона остановите окружение через `docker compose down`, задайте новое имя в `COMPOSE_PROJECT_NAME` и выполните команды запуска снова.

## Отправка события

В [Swagger UI](http://localhost:8080/swagger/index.html) откройте `POST /api/v1/events`, нажмите **Try it out** и вставьте JSON из примера. То же событие можно отправить через `curl`.

```bash
curl -i http://localhost:8080/api/v1/events \
  -H 'Content-Type: application/json' --data-binary @- <<'JSON'
{
  "eventId": "51e54971-57a1-4cca-9416-d4533d8e7951",
  "eventType": "PurchaseCompleted",
  "sellerId": 200,
  "orderId": 501,
  "amountMinor": 150000,
  "currency": "RUB",
  "occurredAt": "2026-12-01T10:00:00Z"
}
JSON
```

Допустимые типы — `PurchaseCompleted` и `RefundCompleted`. `eventId` должен быть непустым UUID, денежная сумма — положительным целым числом в копейках, время — UTC с точностью до секунды в формате `yyyy-MM-ddTHH:mm:ssZ`. Ошибки валидации возвращаются с кодом `400`. Если Kafka не подтвердила публикацию, API возвращает `503`. При повторной отправке одной операции используйте тот же `eventId`.

## Получение отчёта

Пример REST-запроса после прогона демо. gRPC-метод `seller.revenue.v1.RevenueService/GetRevenue` доступен на `localhost:8081`.

```bash
curl -fsS 'http://localhost:8080/api/v1/sellers/100/revenue?from=2026-12-01&to=2026-12-02'
```
