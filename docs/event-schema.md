# Event schema

Every security event in the pipeline has the same shape. It's defined once as a pydantic
model in [`generator/eventgen/schema.py`](../generator/eventgen/schema.py), and the Go
ingest service will validate against the same rules.

The **ground truth** for each event (which scenario it belongs to and how severe it should be)
lives in a **separate label record**, never in the event, so the triage agent can't see it.

## Event

```json
{
  "event_id": "2dbc2134-c30f-446e-8026-695ff8cda88b",
  "timestamp": "2026-12-01T09:48:00.000Z",
  "event_type": "login_success",
  "user": "bob",
  "src_ip": "198.51.100.200",
  "dst_ip": null,
  "country": "DE",
  "details": {"method": "password+mfa"}
}
```

| Field | Type | Required | Rules |
|---|---|---|---|
| `event_id` | UUID (v4) | yes | Unique per event. The ingest service dedupes on it. |
| `timestamp` | string, ISO-8601 | yes | Always UTC, always `YYYY-MM-DDTHH:MM:SS.mmmZ`. Input without a timezone is rejected. Other timezones are converted to UTC. |
| `event_type` | enum | yes | One of the types below. |
| `user` | string | yes | Non-empty. |
| `src_ip` | IPv4 / IPv6 | yes | Where the action came from. |
| `dst_ip` | IPv4 / IPv6 / `null` | no | What it went to (file server, domain controller, remote host). |
| `country` | string | yes | ISO 3166-1 alpha-2 code of `src_ip`, e.g. `IL`, `US`. |
| `details` | object | yes (may be `{}`) | Type-specific fields, see below. |

Unknown fields are **rejected**, not ignored.

## Event types and their `details`

Attacks are not event types. A brute-force attack is just many `login_failure` events, so
the agent has to recognise the pattern itself.

| `event_type` | `details` fields | Notes |
|---|---|---|
| `login_success` | `method`: `password` \| `password+mfa` \| `sso` | |
| `login_failure` | `method`, `reason` (e.g. `invalid_password`) | |
| `file_access` | `path`, `action` (e.g. `read`) | `dst_ip` = file server |
| `logout` | — | |
| `privilege_change` | `action` (e.g. `add_to_group`), `group`, `target_user`, `actor`, optional `change_ticket` | `dst_ip` = domain controller |
| `network_connection` | `protocol`, `dst_port`, `process`, `bytes_out`, `bytes_in` | |

`details` isn't validated per type yet. It's a free-form object.

## Ground-truth label

One label per event, joined on `event_id`. Used only by tests and evals.

```json
{
  "event_id": "2dbc2134-c30f-446e-8026-695ff8cda88b",
  "scenario": "benign_vpn_login",
  "scenario_id": "5f1c...",
  "expected_severity": "low",
  "expected_mitre": null
}
```

| Field | Type | Rules |
|---|---|---|
| `event_id` | UUID | Matches exactly one event. The only field shared with `Event`. |
| `scenario` | enum | See the table below. |
| `scenario_id` | UUID | Same for every event of one scenario run, so events can be grouped. |
| `expected_severity` | `info` \| `low` \| `medium` \| `high` \| `critical` | **Per event.** A scenario-level severity can be derived, e.g. the max. |
| `expected_mitre` | string \| `null` | MITRE ATT&CK technique ID, e.g. `T1110` or `T1078.003`. |

## Scenarios

| Scenario | Events | Expected severity |
|---|---|---|
| `normal_session` | `login_success` → 1–3 `file_access` → `logout` | all `info` |
| `brute_force` | 8–15 `login_failure` from one IP against one user within ~2 min, sometimes then `login_success` | failures `medium`, success `high` (T1110) |
| `impossible_travel` | login from home country, then 10–30 min later from a country ≥ 1000 km away | `info`, then `high` (T1078) |
| `privilege_escalation` | non-admin logs in, then adds **themselves** to `Domain Admins` | `info`, then `high` (T1098) |
| `suspicious_outbound` | internal host uploads 5–50 MB to a **known-bad IP** on port 4444 | `high` (T1071) |

### Benign lookalikes

These have the same *shape* as an attack but are benign on closer inspection. They test the
agent's judgment rather than keyword matching, so the events carry **no** "benign" or "vpn"
hint: the clues are in the counts, the IPs (which need a lookup) and the people involved.

| Scenario | Looks like | Why it's benign | Expected severity |
|---|---|---|---|
| `benign_password_typos` | brute force | only 3–4 slow failures, from the user's usual IP range and home country, then success | all `low` |
| `benign_vpn_login` | impossible travel | the far-away login comes from a **corporate VPN exit IP** | `info`, then `low` |
| `benign_admin_change` | privilege escalation | the actor **is** an admin, adds **someone else** to a non-Domain-Admins group, with a change ticket | `info`, then `low` |

## IP ranges

All external IPs come from RFC 5737 documentation ranges. These are reserved and never routed
on the internet, so the project never flags a real person's IP.

| Range | Used for |
|---|---|
| `10.0.0.0/16` | Internal network (workstations, `10.0.1.10` file server, `10.0.0.5` domain controller) |
| `198.51.100.0/25` | Normal external IPs (users at home) |
| `198.51.100.200`, `.201` | Corporate VPN exit IPs (known-**good**: DE, US) |
| `192.0.2.0/24` | Brute-force sources (**not** on the bad list, so the agent has to spot the pattern) |
| `203.0.113.66`, `.77`, `.99`, `.150` | Known-**bad** IPs (threat-intel list) |
