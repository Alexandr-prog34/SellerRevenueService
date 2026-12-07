#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

topic=seller-revenue.events.v1
group=seller-revenue-service-v1
broker=kafka:29092
base_url="${REPORT_BASE_URL:-http://127.0.0.1:8080}"
events_url="$base_url/api/v1/events"
report_url="$base_url/api/v1/sellers/100/revenue?from=2026-12-01&to=2026-12-02"
wait_seconds="${DEMO_TIMEOUT_SECONDS:-75}"
kafka_cli=(docker compose exec -T -e 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' kafka)

if [[ ! "$wait_seconds" =~ ^[1-9][0-9]{0,3}$ ]]; then
    printf 'DEMO_TIMEOUT_SECONDS must be an integer between 1 and 9999.\n' >&2
    exit 1
fi

purchase_one='{"eventId":"c70d101a-9c52-44e1-bd95-f99d4561ec12","eventType":"PurchaseCompleted","sellerId":100,"orderId":500,"amountMinor":150000,"currency":"RUB","occurredAt":"2026-12-01T10:00:00Z"}'
purchase_two='{"eventId":"db71f074-18bf-4bc8-825b-1e275e8596ee","eventType":"PurchaseCompleted","sellerId":100,"orderId":501,"amountMinor":300000,"currency":"RUB","occurredAt":"2026-12-01T11:00:00Z"}'
refund='{"eventId":"cb5160d5-1402-4c06-a107-a992d9748427","eventType":"RefundCompleted","sellerId":100,"orderId":500,"amountMinor":100000,"currency":"RUB","occurredAt":"2026-12-01T12:00:00Z"}'

publish() {
    local event response status
    for event in "$@"; do
        if ! response="$(curl -sS --max-time 15 --write-out $'\n%{http_code}' \
            --header 'Content-Type: application/json' --data-binary "$event" "$events_url")"; then
            printf 'Could not reach %s.\n' "$events_url" >&2
            return 1
        fi

        status="${response##*$'\n'}"
        if [[ "$status" != 202 ]]; then
            printf 'Expected HTTP 202 from %s, received %s. %s\n' \
                "$events_url" "$status" "${response%$'\n'*}" >&2
            return 1
        fi
    done
}

matches_report() {
    local body=$1 refunds=$2 net=$3
    [[ "$body" =~ \"grossMinor\"[[:space:]]*:[[:space:]]*\"450000\" &&
        "$body" =~ \"refundsMinor\"[[:space:]]*:[[:space:]]*\"$refunds\" &&
        "$body" =~ \"netMinor\"[[:space:]]*:[[:space:]]*\"$net\" ]]
}

wait_for_report() {
    local refunds=$1 net=$2 deadline=$((SECONDS + wait_seconds)) response=''
    while ((SECONDS < deadline)); do
        if response="$(curl -fsS --max-time 4 "$report_url" 2>/dev/null)" &&
            matches_report "$response" "$refunds" "$net"; then
            printf '%s\n' "$response"
            return
        fi
        sleep 1
    done

    printf 'Timed out waiting for 450000 / %s / %s. Last report: %s\n' \
        "$refunds" "$net" "${response:-unavailable}" >&2
    return 1
}

wait_for_commit() {
    local deadline=$((SECONDS + wait_seconds)) groups='' name found_topic partition offset rest
    while ((SECONDS < deadline)); do
        if groups="$("${kafka_cli[@]}" timeout 15s kafka-consumer-groups \
            --bootstrap-server "$broker" --describe --group "$group" 2>/dev/null)"; then
            while read -r name found_topic partition offset rest; do
                if [[ "$name" == "$group" && "$found_topic" == "$topic" && "$partition" == 0 && "$offset" == 4 ]]; then
                    printf 'Kafka committed next offset %s for %s/%s.\n' "$offset" "$found_topic" "$partition"
                    return
                fi
            done <<< "$groups"
        fi
        sleep 1
    done

    printf 'Timed out waiting for committed offset 4 on %s/0. Last group status:\n%s\n' "$topic" "$groups" >&2
    return 1
}

if ! curl -fsS --max-time 5 "$base_url/health/ready" >/dev/null; then
    printf 'The API is not ready. Check docker compose logs app.\n' >&2
    exit 1
fi

if ! latest="$("${kafka_cli[@]}" timeout 30s kafka-get-offsets \
    --bootstrap-server "$broker" --topic "$topic" --time latest)"; then
    printf 'Could not read the latest Kafka offset for %s. Check docker compose logs kafka.\n' "$topic" >&2
    exit 1
fi
if [[ "$latest" != "$topic:0:0" ]]; then
    printf 'The demo requires an empty, one-partition topic. See README for a fresh Compose run.\n' >&2
    exit 1
fi

printf 'Publishing two purchases.\n'
publish "$purchase_one" "$purchase_two"
wait_for_report 0 450000
cached="$(curl -fsS --max-time 4 "$report_url")"
if ! matches_report "$cached" 0 450000; then
    printf 'Unexpected report on the second request: %s\n' "$cached" >&2
    exit 1
fi
printf 'Second request for the same day: %s\n' "$cached"

printf 'Publishing the refund and replaying the first purchase.\n'
publish "$refund" "$purchase_one"
wait_for_commit
wait_for_report 100000 350000
