"""
Write Terraform prerequisites outputs (SP credentials) into .env.

Usage:
    python3 scripts/write_env.py <prereq_dir>

- Creates .env if it doesn't exist.
- Updates existing keys in-place — never duplicates.
- Safe to re-run.
"""

import subprocess
import re
import os
import sys


def tf_output(prereq_dir: str, key: str) -> str:
    result = subprocess.run(
        ["terraform", f"-chdir={prereq_dir}", "output", "-raw", key],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        print(f"ERROR: could not read terraform output '{key}'")
        print(result.stderr.strip())
        sys.exit(1)
    return result.stdout.strip()


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 scripts/write_env.py <prereq_dir>")
        sys.exit(1)

    prereq_dir = sys.argv[1]

    updates = {
        "PRIMARY_SP_CLIENT_ID":       tf_output(prereq_dir, "primary_sp_client_id"),
        "PRIMARY_SP_CLIENT_SECRET":   tf_output(prereq_dir, "primary_sp_client_secret"),
        "SECONDARY_SP_CLIENT_ID":     tf_output(prereq_dir, "secondary_sp_client_id"),
        "SECONDARY_SP_CLIENT_SECRET": tf_output(prereq_dir, "secondary_sp_client_secret"),
    }

    env_file = ".env"
    content = open(env_file).read() if os.path.exists(env_file) else ""

    for key, value in updates.items():
        pattern = re.compile(rf"^{key}=.*$", re.MULTILINE)
        if pattern.search(content):
            content = pattern.sub(f"{key}={value}", content)
        else:
            content = content.rstrip("\n") + f"\n{key}={value}\n"

    with open(env_file, "w") as f:
        f.write(content.strip() + "\n")

    print("Done. .env updated with SP credentials.")
    for key in updates:
        print(f"  {key} = {'*' * 8}  (written)")


if __name__ == "__main__":
    main()
