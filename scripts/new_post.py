"""Local CLI to write & publish a new Nutrition & Performance Journal entry from your Mac.

Usage:
    python scripts/new_post.py
    python scripts/new_post.py --push
"""
import argparse
import json
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
BLOG_PATH = REPO_ROOT / "blog" / "posts.json"
TAGS = ["Diet Experiment", "Pre-Run Fuel", "Long Run Fuel", "Recovery Fuel", "Race Prep", "Training Note"]
FEELS = ["Dialed In", "Solid", "Flat", "Heavy"]
GI_LEVELS = ["Zero Issues", "Mild", "Rough"]


def _choose(prompt: str, options: list[str], default: str) -> str:
    opts = " / ".join(options)
    val = input(f"{prompt} [{opts}] (default: {default}): ").strip()
    if not val:
        return default
    for o in options:
        if o.lower() == val.lower():
            return o
    return val


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish a new Nutrition & Performance Journal entry.")
    parser.add_argument("--push", action="store_true", help="Commit and push to GitHub Pages after rebuilding.")
    args = parser.parse_args()

    print("\n--- New Nutrition & Performance Journal Entry ---\n")
    title = input("Title: ").strip()
    if not title:
        print("Aborted: title is required.")
        sys.exit(1)

    post_date = input(f"Date YYYY-MM-DD (default: {date.today().isoformat()}): ").strip() or date.today().isoformat()
    tag = _choose("Category", TAGS, "Diet Experiment")
    diet_experiment = input("What food / diet experiment did you test?: ").strip()
    gi_comfort = _choose("GI / Stomach comfort", GI_LEVELS, "Zero Issues")
    feel = _choose("Energy & Legs feel", FEELS, "Solid")
    rpe_raw = input("RPE 1-10 (default: 7): ").strip()
    rpe = int(rpe_raw) if rpe_raw.isdigit() else 7
    linked_run = input("Linked session (optional, e.g. 16.0 km · 3:55/km): ").strip()

    print("\nWrite your journal notes below. Press Enter on an empty line twice (or Ctrl+D) when finished:")
    lines: list[str] = []
    empty_streak = 0
    try:
        while True:
            line = input()
            if line == "":
                empty_streak += 1
                if empty_streak >= 2:
                    break
                lines.append("")
            else:
                empty_streak = 0
                lines.append(line)
    except EOFError:
        pass

    body = "\n".join(lines).strip()
    if not body:
        print("Aborted: body is empty.")
        sys.exit(1)

    posts = json.loads(BLOG_PATH.read_text()) if BLOG_PATH.exists() else []
    posts.insert(0, {
        "date": post_date,
        "title": title,
        "tag": tag,
        "diet_experiment": diet_experiment,
        "gi_comfort": gi_comfort,
        "legs_feel": feel,
        "rpe": rpe,
        "linked_run": linked_run,
        "body": body,
    })
    posts.sort(key=lambda p: p.get("date", ""), reverse=True)
    BLOG_PATH.write_text(json.dumps(posts, indent=2) + "\n")
    print(f"\nSaved journal entry to {BLOG_PATH} ({len(posts)} total entries).")

    env = dict(os.environ)
    env.setdefault("ENV", "local")
    env.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
    print("Rebuilding site (docs/index.html)...")
    subprocess.run([sys.executable, str(REPO_ROOT / "scripts" / "local_report.py")], env=env, check=True)

    if args.push:
        subprocess.run(["git", "add", "blog/posts.json", "docs/index.html"], cwd=REPO_ROOT, check=True)
        subprocess.run(["git", "commit", "-m", f"Journal: {title}"], cwd=REPO_ROOT, check=True)
        subprocess.run(["git", "push"], cwd=REPO_ROOT, check=True)
        print("Published live to GitHub Pages!")
    else:
        print("Done! Preview locally at http://localhost:8765 or push blog/posts.json + docs/index.html to publish.")


if __name__ == "__main__":
    main()
