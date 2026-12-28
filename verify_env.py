"""Quick environment verification script for Advanced-Data-Engineering."""

import importlib
import importlib.metadata
import sys


PACKAGES = [
    ("pyspark", "pyspark"),
    ("pandas", "pandas"),
    ("numpy", "numpy"),
    ("faker", "faker"),
    ("dotenv", "python-dotenv"),
    ("requests", "requests"),
    ("pytest", "pytest"),
]


def main() -> int:
    print(f"Python executable: {sys.executable}")
    print(f"Python version:    {sys.version.split()[0]}")
    print("-" * 50)

    failures = 0
    for import_name, dist_name in PACKAGES:
        try:
            importlib.import_module(import_name)
            try:
                version = importlib.metadata.version(dist_name)
            except importlib.metadata.PackageNotFoundError:
                version = "unknown"
            print(f"[OK]   {dist_name:<15} (import: {import_name:<10}) version: {version}")
        except Exception as exc:
            failures += 1
            print(f"[FAIL] {dist_name:<15} (import: {import_name:<10}) error: {exc}")

    print("-" * 50)
    if failures:
        print(f"Verification finished with {failures} failure(s).")
        return 1

    print("All required packages imported successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
