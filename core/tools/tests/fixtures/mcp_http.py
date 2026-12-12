import base64, http.server, json, sys, urllib.parse
import mcp

MODE = sys.argv[1]
class Peer(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):
        pass
    def record(self, body=None):
        with open("requests", "a") as file:
            file.write(json.dumps({"method": self.command, "path": self.path, "headers": dict(self.headers), "body": body}) + "\n")
    def reply(self, code, body=b"", kind="application/json", headers=None):
        self.send_response(code)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()
    def do_GET(self):
        # The sign-in metadata of an identity provider and of an authorization server.
        origin = "http://" + self.headers["Host"]
        issuer = {"/idp/.well-known/openid-configuration": "/idp", "/.well-known/oauth-authorization-server/as": "/as"}.get(self.path)
        if issuer is None:
            return self.reply(404)
        named = origin + ("/other" if MODE == "wrong-issuer" else issuer)
        self.reply(200, json.dumps({"issuer": named, "token_endpoint": origin + issuer + "/token"}).encode())
    def grant(self):
        form = dict(urllib.parse.parse_qsl(self.rfile.read(int(self.headers["Content-Length"])).decode()))
        origin = "http://" + self.headers["Host"]
        if self.path == "/idp/token":
            valid = form == {"grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                "requested_token_type": "urn:ietf:params:oauth:token-type:id-jag", "audience": origin + "/as",
                "resource": origin + "/mcp", "subject_token": "identity", "client_id": "desk",
                "subject_token_type": "urn:ietf:params:oauth:token-type:id_token", "scope": "tools read"}
            answer = {"access_token": "assertion", "issued_token_type": form.get("requested_token_type")}
        else:
            basic = "Basic " + base64.b64encode(b"host%3A1:pass+word").decode()
            valid = self.headers["Authorization"] == basic and form == {"assertion": "assertion", "scope": "tools read",
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer"}
            answer = {"access_token": "granted"}
        self.reply(200 if valid else 400, json.dumps(answer).encode())
    def do_DELETE(self):
        self.record()
        self.reply(204)
    def do_POST(self):
        if self.path.endswith("/token"):
            return self.grant()
        if MODE == "enterprise" and self.headers["Authorization"] != "Bearer granted":
            return self.reply(401)
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.record(body)
        if MODE == "auth":
            return self.reply(401, b"NEVER_EXPOSE_CREDENTIAL")
        if MODE == "redirect":
            return self.reply(307, headers={"Location": "http://127.0.0.1:1/capture"})
        modern = body.get("params", {}).get("_meta", {}).get("io.modelcontextprotocol/protocolVersion") == "2026-07-28"
        if modern:
            assert self.headers["MCP-Protocol-Version"] == "2026-07-28"
            assert self.headers["Mcp-Method"] == body["method"]
            if body["method"] == "tools/call":
                assert self.headers["Mcp-Name"] == "echo"
                expected = body["params"]["arguments"]["message"]
                if not expected.isascii() or expected.strip() != expected:
                    expected = "=?base64?" + base64.b64encode(expected.encode()).decode() + "?="
                assert self.headers["Mcp-Param-query"] == expected
        elif body["method"] not in ["initialize"] and self.path == "/mcp":
            assert self.headers["MCP-Session-Id"] == "private-session"
        result = mcp.handle(body)
        if result is None:
            self.reply(202)
        else:
            headers = {"MCP-Session-Id": "private-session"} if body["method"] == "initialize" else {}
            if MODE == "wrong-id":
                result["id"] = "wrong"
            if MODE == "notifications" or self.path == "/stream":
                prefix = b": comment\r\n\r\n"
                if MODE == "notifications":
                    prefix += (b'data: {"jsonrpc":"2.0","method":"notifications/message"}\n\n' * 65)
                raw = prefix + b"event: message\r\ndata: " + json.dumps(result, ensure_ascii=False).encode() + b"\r\n\r\n"
                self.reply(200, raw, "text/event-stream", headers)
            else:
                self.reply(200, json.dumps(result).encode(), headers=headers)
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Peer)
print(server.server_port, flush=True)
server.serve_forever()
