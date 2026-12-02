# Second Vercel function for the heavy work (syncs, cache builds, crons; see vercel.json rewrites), so it never shares
# an instance with — and stalls — the dashboard's own requests in api/index.py. Same app, same handler.
import pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from velocity import Handler  # noqa: E402


class handler(Handler):
    pass
