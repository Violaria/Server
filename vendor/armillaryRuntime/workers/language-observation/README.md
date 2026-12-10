# Workspace language observations

Register `workspace.language.observe` with the Host's worker mechanism.
Use the `capability.json` definition, an absolute worker directory with pinned
files, and `isolation: {"kind":"sandbox","workspace":"read"}` with network
disabled. Add the tool only to recipes and roles that may read workspace
source. The worker expects the sanctioned workspace path from its invocation
context.

Run `python3 -u worker.py /absolute/language.json`. Include the configuration
alongside the worker in its file pins. The language server's executable must
be visible from the sandbox. For packaged servers outside system paths,
configure the minimum read-only runtime paths it needs.

```json
{
  "program": "/absolute/bin/language-server",
  "sha256": "REPLACE_WITH_64_LOWERCASE_HEX_DIGITS",
  "arguments": [],
  "extensions": {".py":"python"},
  "timeoutSeconds": 10
}
```

Each call opens a pinned language-server process and completes the
initialize, document open, query, document close and shutdown lifecycle.
Use a workspace-relative file and a zero-based UTF-16 position for hover
or definition. Document symbols take the file alone. Definition results
resolve inside the mounted workspace. Requests that need edits or other
client-provided effects are refused. If the deadline expires, the worker
terminates its language server. The Host's existing worker cancellation
and process group cover the rest of the sandbox lifetime.

The wire format and request methods follow [Language Server Protocol 3.17](https://microsoft.github.io/language-server-protocol/specifications/lsp/3.17/specification/).
