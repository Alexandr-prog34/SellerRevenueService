using System.Globalization;
using System.Text;
using System.Text.Json;
using SellerRevenueService.Domain;

namespace SellerRevenueService.Infrastructure.Kafka.Serialization;

public static class RevenueEventParser
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    public static bool TryParse(
        string? key, byte[]? payload, out RevenueEvent? item, out Guid? parsedId, out string error)
    {
        item = null;
        parsedId = null;
        if (payload is null)
        {
            error = "Missing JSON payload.";
            return false;
        }

        try
        {
            using var document = JsonDocument.Parse(StrictUtf8.GetString(payload));
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                error = "The payload must be a JSON object.";
                return false;
            }

            var rawId = ReadString(root, "eventId");
            if (rawId?.Length != 36 || !Guid.TryParseExact(rawId, "D", out var id))
            {
                error = "eventId must be a UUID in D format.";
                return false;
            }

            parsedId = id;
            if (id == Guid.Empty)
            {
                error = "eventId must be nonempty.";
                return false;
            }

            var eventType = ReadString(root, "eventType") switch
            {
                "PurchaseCompleted" => RevenueEventType.PurchaseCompleted,
                "RefundCompleted" => RevenueEventType.RefundCompleted,
                _ => (RevenueEventType?)null,
            };

            if (eventType is null)
            {
                error = "Unsupported eventType.";
                return false;
            }

            if (!TryReadPositiveInt64(root, "sellerId", out var sellerId)
                || !TryReadPositiveInt64(root, "orderId", out var orderId)
                || !TryReadPositiveInt64(root, "amountMinor", out var amountMinor))
            {
                error = "sellerId, orderId and amountMinor must be positive JSON int64 numbers.";
                return false;
            }

            if (key != sellerId.ToString(CultureInfo.InvariantCulture))
            {
                error = "The Kafka key must match sellerId in canonical decimal form.";
                return false;
            }

            if (ReadString(root, "currency") != RevenueEvent.SupportedCurrency)
            {
                error = "Unsupported currency.";
                return false;
            }

            if (!DateTimeOffset.TryParseExact(
                ReadString(root, "occurredAt"), "yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var occurredAt))
            {
                error = "occurredAt must be a valid UTC timestamp in yyyy-MM-ddTHH:mm:ssZ format.";
                return false;
            }

            item = new RevenueEvent(id, eventType.Value, sellerId, orderId, amountMinor,
                RevenueEvent.SupportedCurrency, occurredAt);
            error = string.Empty;
            return true;
        }
        catch (JsonException)
        {
            error = "Malformed JSON payload.";
            return false;
        }
        catch (DecoderFallbackException)
        {
            error = "The JSON payload is not valid UTF-8.";
            return false;
        }
        catch (InvalidOperationException)
        {
            error = "A JSON string contains an invalid Unicode escape.";
            return false;
        }
    }

    private static string? ReadString(JsonElement root, string name)
    {
        if (!root.TryGetProperty(name, out var property) || property.ValueKind != JsonValueKind.String)
        {
            return null;
        }

        return property.GetString();
    }

    private static bool TryReadPositiveInt64(JsonElement root, string name, out long value)
    {
        value = 0;
        return root.TryGetProperty(name, out var property)
            && property.ValueKind == JsonValueKind.Number
            && property.TryGetInt64(out value)
            && value > 0;
    }
}
