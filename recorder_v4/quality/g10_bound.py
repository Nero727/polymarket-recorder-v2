"""g10_bound.py -- G10 REST evidence bound to the exact view it was computed on (QMS #113 B5).

Runs the pinned book_verify.verify on one session view and writes {"binding": ..., "evidence": ...}.  The binding is
segments.g10_binding: the session and build, every chunk's gz and manifest sha256, and the book_verify.py and
SHA256SUMS hashes.  segments.py admits a window only on evidence whose binding matches its own view.

Memory: book_verify reads its view through raw_replay.iter_envelopes, which holds whole streams in memory (8-10 GB
for three night hours).  Here the pinned verify() is given its documented `streams` argument instead: one ChunkStream
per stream, which re-reads the stream from disk in ordinal order on every pass (the same envelopes in the same order
as iter_envelopes, which sorts by ordinal; out-of-order input is a STOP).  verify() only iterates the streams and
tests `pmb` for emptiness, so its rules are unchanged.  --in-memory runs the unmodified path for comparison.

Usage:  python g10_bound.py PACKAGE_DIR VIEW_SESSION_DIR OUT_JSON [--in-memory]
"""
from __future__ import annotations

import gzip
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import segments as sg  # noqa: E402


class ChunkStream:
    """Re-iterable envelopes of one stream, read from the view's chunk files in ordinal order on every pass."""

    def __init__(self, sd: Path, stream: str) -> None:
        firsts = []
        for f in sorted(sd.glob(f"{stream}_*.jsonl.gz")):      # the files raw_replay.iter_envelopes reads
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                line = fh.readline()
            if line:
                firsts.append((json.loads(line)["o"], f))
        self.files = [f for _, f in sorted(firsts)]

    def __bool__(self) -> bool:
        return bool(self.files)

    def __iter__(self):
        last = -1
        for f in self.files:
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                for line in fh:
                    e = json.loads(line)
                    if e["o"] <= last:
                        raise SystemExit(f"STOP: {f.name}: ordinal {e['o']} after {last}")
                    last = e["o"]
                    yield e


def main(argv: list[str]) -> int:
    in_memory = "--in-memory" in argv
    package, view, out = [a for a in argv if a != "--in-memory"]
    sys.path.insert(0, package)
    import book_verify as bv
    import raw_capture as rc
    sd = Path(view)
    sm = json.load(open(sd / "session_manifest.json", encoding="utf-8"))
    before = sg.g10_binding(sd, sm, Path(package))
    if in_memory:
        ev = bv.verify(sd)
    else:
        ev = bv.verify(sd, streams={s: ChunkStream(sd, s) for s in rc.STREAMS})
    after = sg.g10_binding(sd, sm, Path(package))
    if before != after:
        raise SystemExit("STOP: the view changed while it was verified")
    before["method"] = "in_memory" if in_memory else "streamed"
    tmp = Path(out + ".tmp")                     # atomic: an interrupted run never leaves a partial evidence file
    tmp.write_text(json.dumps({"binding": before, "evidence": ev}, indent=1, default=str), encoding="utf-8")
    tmp.replace(out)
    print(f"G10 result {ev['result']}; full windows {ev['full_windows']}; mismatches {len(ev['mismatches'])}; "
          f"files bound {len(before['files'])}; {before['method']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
