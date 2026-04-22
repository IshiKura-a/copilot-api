import http.server
import json
import os
import time

DUMP_DIR = os.path.join(os.path.dirname(__file__), "dumps")
os.makedirs(DUMP_DIR, exist_ok=True)
counter = 0

class DumpHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        global counter
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length).decode("utf-8") if length else ""

        counter += 1
        filename = f"{counter:03d}_{int(time.time())}.json"
        filepath = os.path.join(DUMP_DIR, filename)

        print(f"\n=== {self.command} {self.path} ===")
        if body:
            try:
                parsed = json.loads(body)
                with open(filepath, "w") as f:
                    json.dump(parsed, f, indent=2)
                print(f"Saved to {filepath}")
            except Exception:
                with open(filepath, "w") as f:
                    f.write(body)
                print(f"Saved raw to {filepath}")

        response = json.dumps({
            "id": "dump",
            "object": "chat.completion",
            "created": 0,
            "model": "dump",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "dumped"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
        })
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(response.encode())

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"dump server")

    def log_message(self, format, *args):
        pass

print("Dump server listening on :4141", flush=True)
http.server.HTTPServer(("0.0.0.0", 4141), DumpHandler).serve_forever()
