"""g10_bound.py -- G10 REST evidence bound to the exact view it was computed on (QMS #113 B5).

Runs the pinned book_verify.verify on one session view and writes {"binding": ..., "evidence": ...}.  The binding is
segments.g10_binding: the session and build, every chunk's gz and manifest sha256, and the book_verify.py and
SHA256SUMS hashes.  segments.py admits a window only on evidence whose binding matches its own view.

book_verify loads the view into memory, so a view here is a few hours (a day is covered by several views, each
window fully inside one of them).

Usage:  python g10_bound.py PACKAGE_DIR VIEW_SESSION_DIR OUT_JSON
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import segments as sg  # noqa: E402


def main(argv: list[str]) -> int:
    package, view, out = argv
    sys.path.insert(0, package)
    import book_verify as bv
    sd = Path(view)
    sm = json.load(open(sd / "session_manifest.json", encoding="utf-8"))
    before = sg.g10_binding(sd, sm, Path(package))
    ev = bv.verify(sd)
    after = sg.g10_binding(sd, sm, Path(package))
    if before != after:
        raise SystemExit("STOP: the view changed while it was verified")
    Path(out).write_text(json.dumps({"binding": before, "evidence": ev}, indent=1, default=str), encoding="utf-8")
    print(f"G10 result {ev['result']}; full windows {ev['full_windows']}; mismatches {len(ev['mismatches'])}; "
          f"files bound {len(before['files'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
