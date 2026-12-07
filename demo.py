from pathlib import Path
from tempfile import TemporaryDirectory

from test_scrape import exercise


with TemporaryDirectory() as folder:
    first, failure, retained, expired, recovered = exercise(Path(folder) / "readings.db")
    print(f"initial={first}")
    print(f"scrape={failure} after_reopen={retained} at_expiry={expired}")
    print(f"recovered={recovered}")
