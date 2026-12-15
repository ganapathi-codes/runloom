# Consumer API

Use service accounts for backend integrations, not for browser sign-in.

## Start an integration

1. Create a service account with narrow scopes and explicit workflow/version grants.
2. Store its one-time-visible secret securely.
3. Obtain a Keycloak client-credentials token for the execution API audience.
4. List granted workflows, start a published main workflow, then inspect your own runs, deliver a decision to a waiting Callback node, or request cancellation.

Use a stable idempotency key when retrying the same start request. Follow the request and retry contract below; a new key can create new work.

## Send a file to a callback

Request an upload, PUT the raw file bytes, then send the file ID with your result. The workflow waits for that final callback. Keep your Runloom token out of requests to signed cloud URLs.

[See the upload diagrams and curl example](/api/consumer#attach-pdf-evidence-to-a-callback).

## Access boundaries

Tokens require the appropriate `workflows:read`, `runs:start`, `runs:read`, `runs:callback` or `runs:cancel` scope and grants. Run visibility is consumer-owned, not every run in the team.

Child workflows cannot start directly. Consumer pause/resume and Studio management operations are not supported. Quotas and redaction apply.

Use the OpenAPI controls below for exact requests and schemas. **Open installed Swagger** sends real requests to your selected installation.
