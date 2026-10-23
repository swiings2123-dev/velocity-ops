# Vercel entry point: every path is rewritten here (see vercel.json); the app lives in velocity.py.
import pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from velocity import Handler  # noqa: E402


class handler(Handler):
    pass
