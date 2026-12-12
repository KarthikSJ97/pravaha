# GitHub Archive public events (raw)

Source: [GitHub Archive](https://www.gharchive.org/) hourly NDJSON. Each **raw Kafka message**
on `pravaha.github.raw.events` is one JSON object (UTF-8) with the shape below.

## Required fields (normalizer contract v1)

| Field | Type | Use |
|-------|------|-----|
| `id` | string | `source_event_id`; Kafka key |
| `type` | string | GitHub event type (e.g. `PushEvent`) |
| `created_at` | string (RFC3339) | `event_time` candidate |
| `actor` | object | Retained in envelope `payload` |
| `repo` | object | Retained in envelope `payload` |
| `payload` | object | Type-specific body; retained verbatim |

Optional fields such as `public` and `org` are passed through in the envelope `payload` JSON
without requiring OSM-style `entity_type` / `operation` fields.

## Envelope mapping (implemented slice 6)

- `source=github`
- `source_event_id` ← `id`
- `source_cursor` ← `pravaha-github-archive-hour` header or archive hour from metadata
- `payload_format=github.archive.v1`
- `payload` ← full raw GH Archive JSON object

## Example

```json
{
  "id": "1234567890",
  "type": "WatchEvent",
  "actor": {"id": 1, "login": "octocat"},
  "repo": {"id": 2, "name": "octocat/Hello-World"},
  "payload": {},
  "public": true,
  "created_at": "2026-12-12T09:15:00Z"
}
```

Fixture: `src/contracts/github-event/v1/testdata/minimal.json`.