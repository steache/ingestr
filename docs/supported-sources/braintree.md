# Braintree

[Braintree](https://www.braintreepayments.com/) is a payments gateway owned by PayPal. This source reads a merchant's gateway through the [Braintree GraphQL API](https://developer.paypal.com/braintree/graphql/reference/): transactions with their full status history (including why a payment was declined or rejected), refunds, disputes and the merchant accounts.

## URI format

```plaintext
braintree://?public_key=<public_key>&private_key=<private_key>
braintree://?public_key=<public_key>&private_key=<private_key>&environment=sandbox
```

URI parameters:

- `public_key`, `private_key`: Required. The API key pair from the Control Panel (Settings → API Keys). The pair inherits the role of the user who created it, so create it under a read-only API user.
- `merchant_id`: Optional, informational. The key pair already identifies the merchant.
- `environment`: Optional. `production` (default) or `sandbox`. These are **different hostnames**, not a path.
- `version`: Optional. The `Braintree-Version` header, `YYYY-MM-DD`, default `2026-10-07`. It pins schema behaviour to a date; change it deliberately.
- `rate_limit`: Optional. Requests per second, default `5`.

## Example usage

```bash
ingestr ingest \
  --source-uri 'braintree://?public_key=<public_key>&private_key=<private_key>' \
  --source-table transactions \
  --dest-uri duckdb:///braintree.duckdb \
  --dest-table main.transactions \
  --interval-start 2026-09-01
```

## Tables

| Table | Primary key | Incremental | Strategy | Data |
|---|---|---|---|---|
| `transactions` | `id` | `createdAt` (window) | merge | Charges with status history, processor response, decline / rejection events, card brand and last4, disbursement date |
| `refunds` | `id` | `createdAt` (window) | merge | Refunds with the refunded transaction |
| `disputes` | `id` | — (full snapshot) | merge | Chargebacks, retrievals and pre-arbitrations with reason, deadlines, evidence metadata and status history |
| `merchant_accounts` | `id` | — (full snapshot) | merge | The merchant's accounts (currency, status, default flag) |

`transactions` and `refunds` are searched on `createdAt` between `--interval-start` and `--interval-end` (default: from 2015 to now), in 30-day chunks. A payment's status keeps changing for days after creation, so re-reading a recent window on every run and merging on `id` is how rows stay current.

`disputes` is read in full on every run on purpose: a dispute's status changes for months after it is received, and the volume is small.

### Page size

Braintree allows at most 50 rows per page and answers a page in about 2–3 seconds, so a large backfill runs at roughly 20 rows per second.

### Empty windows

A window that returns no rows creates no table (`no inferred columns; skipping ingestion`). Run a wide first interval before relying on narrow nightly windows.

### Personal data

No customer or cardholder identity fields are requested: rows carry the customer id, card brand, last four digits and expiry only. Nested objects (amounts, processor responses, status history) are emitted as JSON.

### Errors

Braintree answers most failures as HTTP 200 with an `errors` array; the source surfaces the error class, for example `AUTHENTICATION: Authentication credentials are invalid.` for a wrong key pair or a key used against the wrong environment.
