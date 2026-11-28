"""PreToolUse (Edit|Write): refuse to modify the real .env (secrets, gitignored)."""
import json
import os
import sys

path = (json.load(sys.stdin).get("tool_input") or {}).get("file_path", "")
if os.path.basename(path) == ".env":
    print("Blocked: .env holds secrets and is gitignored. Edit .env.example "
          "(keep placeholders) or ask the user to change .env.", file=sys.stderr)
    sys.exit(2)
