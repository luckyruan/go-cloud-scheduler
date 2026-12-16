"""Populate the shared Compose model volume with a verified Qwen GGUF."""

import hashlib
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
import time
from urllib.request import urlopen


MODEL = Path("/weights/qwen.gguf")
SHA256 = "7671c0c304e6ce5a7fc577bcb12aba01e2c155cc2efd29b2213c95b18edaf6ed"


def verify(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest() == SHA256


def fetch(url):
    if MODEL.exists() and verify(MODEL):
        print("Using verified cached Qwen model")
        return
    for attempt in range(1, 4):
        with NamedTemporaryFile(dir=MODEL.parent, delete=False) as file:
            partial = Path(file.name)
        try:
            digest = hashlib.sha256()
            with urlopen(url, timeout=40) as response, partial.open("wb") as file:
                while chunk := response.read(1 << 20):
                    digest.update(chunk)
                    file.write(chunk)
            if digest.hexdigest() != SHA256:
                raise ValueError("unexpected Qwen model SHA-256")
            partial.chmod(0o644)
            partial.replace(MODEL)
            print("Verified and cached Qwen model")
            return
        except (OSError, ValueError) as error:
            if attempt == 3:
                raise
            print(f"Model download failed on attempt {attempt}: {error}")
            time.sleep(attempt)
        finally:
            partial.unlink(missing_ok=True)


if __name__ == "__main__":
    fetch(os.environ["REPORT_MODEL_URL"])
