"""Small helpers with no Spark dependency (easy to unit test anywhere)."""
from urllib.parse import unquote, urlparse


def normalize_path(p: str) -> str:
    """file:/x, file:///x and /x are the same file - compare them as one form."""
    if p.startswith("file:"):
        return unquote(urlparse(p).path)
    return p
