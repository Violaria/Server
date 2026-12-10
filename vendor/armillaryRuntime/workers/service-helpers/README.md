# Configured service helpers

A small MCP stdio adapter preserves the operator-authored `getCurrentTime`,
`getServerStatus`, and `getRadioStatus` behaviors without calling Letta.
This optional adapter uses Python 3's standard library; the MCP client,
permissions, Session lifecycle, approval and recovery remain in Rust.

Invoke `python3 -u server.py /absolute/config.json`. Enable only the configured
sections. Pin the executable, `server.py`, and the configuration file in the Host
MCP entry. Bind discovered descriptors explicitly; all three helpers have no
input arguments and a `none` side-effect policy.

```json
{
  "time": {"timezone": "Asia/Shanghai"},
  "host": {
    "timeoutSeconds": 5,
    "maxOutputBytes": 16384,
    "commands": [
      {"name": "memory", "program": "/usr/bin/free", "sha256": "REPLACE_WITH_SHA256", "arguments": ["-h"]}
    ]
  },
  "radio": {"endpoint": "http://127.0.0.1:18080/api/nowplaying/STATION", "timeoutSeconds": 5}
}
```

For host-status coverage, configure pinned `nvidia-smi` with
`--query-gpu=name,memory.total,memory.used,memory.free,utilization.gpu,temperature.gpu`
and `--format=csv`, `free -h`, `df -h` for the mounted volumes, and `uptime`.
No command, timezone or endpoint comes from model arguments. Nonzero exits,
changed binaries, timeout and excess output are reported as unavailable; errors
never copy environment, command exceptions or credential data. Radio redirects
are rejected; missing fields remain unknown instead of inventing zero listeners
or an offline state. Results use English field names and bounded structured data.

Original private source hashes are recorded in Armillary's
`docs/migration/mcp-tool-source-map.json`. The original helpers hard-coded a
UTC+8 display, PATH command lookup with unbounded captured output, and a fixed
radio URL with raw exception strings. This adapter makes those choices explicit
and bounded while preserving the observations.

## Operator tools

The optional `operatorTools` section enables one entry per operation. Pin
`server.py`, the operator configuration and the backend programs or scripts in
the stdio Host configuration. The operator owns backend-specific modem,
controller, station, destination and SSH trust configuration. The worker never
uses Letta to dispatch these operations. Configure backend processes to exit
after their bounded operation.

Register mutating or synchronizing tools with `sideEffect: reconcile` and put
the same names in the recipe's `allowedTools` and `requireApproval`. Use
`sideEffect: none` for `getPublicIp` and a genuinely read-only `pduStatus`
backend. A lost result after dispatch closes the connection. Examine the target
before making another call.

```json
{
  "operatorTools": {
    "getPublicIp": {
      "endpoint": "http://127.0.0.1:18080/ip",
      "timeoutSeconds": 4
    },
    "sendNtfy": {
      "endpoint": "https://notify.example.invalid/",
      "timeoutSeconds": 4,
      "topics": ["station"],
      "tokenEnvironment": "NOTIFICATION_TOKEN"
    },
    "sendSms": {
      "timeoutSeconds": 10,
      "command": {
        "program": "/absolute/operator/send-sms",
        "sha256": "REPLACE_WITH_64_LOWERCASE_HEX_DIGITS",
        "arguments": []
      }
    }
  }
}
```

The IP observer returns a plain IPv4 or IPv6 address. Notifications use the
ntfy JSON publish interface and return its event ID. Supply secrets through
`secretEnvironment` in the Host's MCP entry. Use HTTPS for a remote credentialed
notification service. Timeout is 1–30 seconds and program output is at most
32 KiB. Command entries append the following positional arguments after the
operator's fixed arguments.

| Tool | Backend arguments |
| --- | --- |
| `checkSteamFriends` | Days to show, 7 by default |
| `querySms` | Maximum messages, then the caller's number filter or an empty string |
| `deleteSms` | `true` or `false` for the optional local junk cleanup |
| `sendSms` | Validated phone number and message |
| `requestRadioSong`, `sendSong` | A private copy of the selected file, at most 128 MiB. Both entries require an `audioRoot`. |
| `acControl` | Mode, temperature and fan |
| `acDefault` | This entry maps preset names to pinned programs in `presets`. Only the selected preset's fixed arguments are used. |
| `pduStatus`, `wakeLaptop`, `wakeMainComputer` | Fixed arguments only |

OpenSSH or another PDU status backend must use operator-owned trust material.
The audio backend must consume the staged file before returning. It is deleted
when the call completes. A program which reports success should write a short
receipt to stdout. Standard error is discarded.

The native `ListTools` tool is separately enabled by a recipe or delegated
Agent role. It reports the names and descriptions frozen for that execution.
