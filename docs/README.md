# Диаграммы SellerRevenueService

## Архитектура

`EventsController` принимает покупки и возвраты по HTTP. Producer публикует события в Kafka, а Consumer передаёт их на пакетную обработку. Оба работают в одном ASP.NET Core приложении. REST и gRPC отчётов используют общий сервис чтения из PostgreSQL и Redis.

![Компоненты SellerRevenueService и связи между ними](diagrams/architecture.svg)

[PlantUML](diagrams/architecture.puml) · [SVG](diagrams/architecture.svg) · [PNG](diagrams/architecture.png)

## Обработка событий

`202 Accepted` подтверждает публикацию события в Kafka. Фоновая обработка выполняется отдельно, в своей транзакции PostgreSQL. После неё сервис удаляет затронутые ключи Redis и подтверждает offset. Повторную доставку обрабатывает дедупликация по `event_id`.

![Последовательность обработки пакета Kafka](diagrams/event-processing.svg)

[PlantUML](diagrams/event-processing.puml) · [SVG](diagrams/event-processing.svg) · [PNG](diagrams/event-processing.png)

## Получение отчёта

Отчёт за один UTC-день может вернуться из Redis. Отчёт за более длинный период формируется из дневных сумм PostgreSQL.

![Последовательность получения отчёта через REST или gRPC](diagrams/report-request.svg)

[PlantUML](diagrams/report-request.puml) · [SVG](diagrams/report-request.svg) · [PNG](diagrams/report-request.png)

## Как обновить изображения

Из корня проекта выполните команды с локальным `plantuml.jar`. Для схемы компонентов нужен Graphviz. [Документация PlantUML](https://plantuml.com/command-line)

```bash
java -Djava.awt.headless=true -jar plantuml.jar -charset UTF-8 -nometadata -tsvg docs/diagrams
java -Djava.awt.headless=true -jar plantuml.jar -charset UTF-8 -nometadata -tpng docs/diagrams
```
