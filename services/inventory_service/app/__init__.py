import sys
from pathlib import Path

# Make the repository's shared package importable when running from this folder.
_REPO_ROOT = str(Path(__file__).resolve().parents[3])
if _REPO_ROOT not in sys.path:
    sys.path.append(_REPO_ROOT)
