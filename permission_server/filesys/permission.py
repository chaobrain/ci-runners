"""Platform grants only. The service itself is not connected yet."""
from ..common import Time_Valid


def Filesys_Valid(grant):
    return isinstance(grant, dict) and set(grant) == {"expires_at"} and Time_Valid(grant["expires_at"])
