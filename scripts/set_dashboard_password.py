"""
Sets the dashboard login (username + password) in .env -- run it wherever the
bot's .env lives:

    python3 scripts/set_dashboard_password.py            # asks for both
    python3 scripts/set_dashboard_password.py --env /opt/nexus/app/.env

Only a scrypt hash of the password is written (DASHBOARD_PASSWORD_HASH), never
the password. Standard library only, so the server's own python3 runs it.
Restart the API afterwards so it reads the new .env:
    docker compose up -d        (server)   /  restart the API process (PC)
"""
import argparse
import getpass
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from core.password_hash import hash_password  # noqa: E402

MIN_PASSWORD_LENGTH = 10
USERNAME_RE = re.compile(r"^[A-Za-z0-9._@-]{3,64}$")


def set_env_value(lines, key, value):
    """Replaces KEY=... (first occurrence) or appends it."""
    for i, line in enumerate(lines):
        if line.split("=", 1)[0].strip() == key and not line.lstrip().startswith("#"):
            lines[i] = f"{key}={value}"
            return lines
    return lines + [f"{key}={value}"]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Set the dashboard login in .env")
    parser.add_argument("--env", default=str(Path(__file__).resolve().parent.parent / ".env"), help="path to .env")
    args = parser.parse_args(argv)
    env_path = Path(args.env)
    if not env_path.exists():
        print(f"No .env at {env_path} -- pass --env with its path.")
        return 1

    username = input("Dashboard username: ").strip()
    if not USERNAME_RE.match(username):
        print("Use 3-64 letters, digits or . _ @ - for the username.")
        return 1
    password = getpass.getpass(f"Password (at least {MIN_PASSWORD_LENGTH} characters): ")
    if len(password) < MIN_PASSWORD_LENGTH:
        print(f"Too short -- at least {MIN_PASSWORD_LENGTH} characters.")
        return 1
    if getpass.getpass("Password again: ") != password:
        print("The two passwords don't match. Nothing was changed.")
        return 1

    lines = env_path.read_text(encoding="utf-8").splitlines()
    lines = set_env_value(lines, "DASHBOARD_USERNAME", username)
    lines = set_env_value(lines, "DASHBOARD_PASSWORD_HASH", hash_password(password))
    env_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Dashboard login saved to {env_path} (password stored only as a hash).")
    print("Restart the API to use it: on the server `docker compose up -d`.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
