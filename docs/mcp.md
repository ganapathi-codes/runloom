# Connect a workflow client to Runloom MCP

The Model Context Protocol (MCP) lets a client discover Runloom node types, develop and test drafts, publish a reviewed version, and operate published workflows. The endpoint is `/api/v1/mcp` on your Studio/API origin. The gateway routes it to Workflows. Auth manages credentials. An existing installation needs the updated services and Studio assets together.

## Connect as an editor or administrator

1. Select your organization and team in Runloom Studio. Open **MCP → My connections** and select **Enable for me**.
2. Name your connection, select its project and permissions, choose an expiry of 1–365 days, and select **Create connection**. The node catalog is available even with no operation permissions.
3. Copy the personal token before dismissing it. Configure a remote Streamable HTTP server in your MCP client using the **Server URL** shown in Studio. Configure the HTTP header `Authorization: Bearer <personal-token>` in the client's credential store. Use HTTPS outside local development.
4. Use `get_workflow_contract` for the full workflow JSON Schema. Ask the client to call `list_node_types` and `get_node_definition`. The latter returns the installed schema, a node example, expression hints and the example's output schema.
5. Use **Revoke** to disconnect a single client. **Disable access** invalidates every personal connection you created in this team. Re-enabling access requires new credentials. Removing the user's editor or admin access prevents further calls.

## Author and publish a workflow

1. Grant `drafts:read` for discovery and validation and `drafts:write` for changes. Call `list_projects` and `list_workflows` to locate the destination. A workflow argument accepts an ID or a unique name within the connection's authoring scope. Select an ID when names are ambiguous.
2. Use `create_draft` for a new definition. Runloom generates its ID. For an existing definition call `get_draft` and retain its revision. Use `validate_draft` with the complete workflow JSON to check it. Use `save_draft` to replace its editable contents or `add_node`, `update_node` and `remove_node` to change a single node. Updating a container node replaces its nested steps. Include the revision in each edit.
3. Runloom honors active Studio edit locks, including your own open editor. Save and release the Studio editor before retrying. If another save or publish changed the revision, read the draft again and review your edits against it.
4. `test_draft` requires `drafts:test`, the reviewed revision and an optional input object. A draft test executes real activities and can send messages, call external services, change data or incur provider costs. Use `get_run` with `runs:read` to inspect permitted results.
5. Call `publish_draft` with `workflows:publish` and the exact reviewed revision. Publishing creates an immutable version. Starting that version is a separate action.
6. To promote a version between installations, use `export_release` in the source and `preview_transfer` in the destination. Select `mode: import` and `destination_action: create` or `upgrade`. Import requires administrator access. For a same-team copy select `mode: duplicate`. Review the candidate, then call `apply_transfer` with the proposed ID and expected fingerprint. The result is a draft. See the [workflow release guide](projects.md).

## Connect a service account

1. In **MCP → Service accounts**, a team administrator selects **Create MCP service account**. The creation form preselects `mcp:access`. Choose published versions in **Allowed versions** when granting execution access. For an existing account whose immutable scopes omit MCP, create a separate account. Published execution also requires the corresponding consumer scopes and explicit workflow/version grants. An authoring-only account may have zero published grants.
2. Under **MCP → Service accounts**, select the account, a project, permissions and expiry. Use **Select all permissions** to select or clear the available connection permissions. Copy the connection ID from the table. The authoring project controls draft access. Published execution uses the account's version grants. Team configuration permissions apply to the whole team.
3. Obtain a Keycloak client-credentials token with the execution audience and the `mcp:access` scope. Use the [consumer authentication guide](consumer-api.md). For an externally managed realm, provision the new client scope before creating accounts that request it.
4. Exchange that token at the same installation. The response contains an MCP-only bearer token valid for up to five minutes. Automations should cache it in memory and renew as needed. Expiry or revocation of the connection also stops access.

```sh
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${EXECUTION_TOKEN}" \
  -H 'Content-Type: application/json' \
  --data '{"connection":"<connection-id>"}' \
  "${RUNLOOM_URL}/api/v1/mcp/token"
```

Run the exchange in a private terminal. The response contains a live credential. Keep it out of CI logs.

## Execution, configuration and audit permissions

| Operation | Connection permission and behavior |
| --- | --- |
| Discover callable versions | `workflows:read` for `list_published`. Use its `next_cursor` as `after` for the next page. |
| Start | `runs:start` for `start_run`. Supply a published main version and an `idempotency_key` of 8–200 characters. Retry an ambiguous start with the same key and arguments. |
| Inspect or cancel | `runs:read` for `list_runs` and `get_run`, or `runs:cancel` for `cancel_run`. Listing covers runs started by the identity. Personal detail access follows Studio's run-payload policy. Published service-account results follow consumer ownership and field grants. |
| Team configuration | Grant separate `read`, `create`, `update` or `delete` permissions on `variables`, `secrets` or `connections`. Editors can read and create. Variables accept JSON values. Secrets accept strings and database connections accept the [connection configuration](database-connections.md). Reads of secrets and connections return metadata without credentials. |
| Audit | **MCP → Audit activity** shows recent credential activity, tool calls and their outcomes. Editors see their own records. Team administrators see team activity. Filter by actor, action, connection, target or date. |

For errors after a write, inspect the audit record and the destination draft or run before retrying. Draft creation and testing can create additional records if repeated.
