"""Separate an unmodified PRP application from Kwik or relink it for local use."""
import argparse
from pathlib import Path
import zipfile


def relink(prp, dest, replacement):
    dest.mkdir(parents=True, exist_ok=True)
    out = dest / ("prp-relinked.jar" if replacement else "prp-only.jar")
    with zipfile.ZipFile(prp) as source, zipfile.ZipFile(out, "x", zipfile.ZIP_DEFLATED) as result:
        for entry in source.infolist():
            if entry.filename.startswith(("tech/kwik/", "META-INF/kwik/")):
                continue
            result.writestr(entry, source.read(entry))
        if replacement:
            with zipfile.ZipFile(replacement) as library:
                if "tech/kwik/core/QuicConnection.class" not in library.namelist():
                    raise ValueError("Expected a Kwik core JAR")
                for entry in library.infolist():
                    if entry.filename.startswith(("tech/kwik/", "META-INF/kwik/")):
                        result.writestr(entry, library.read(entry))
        else:
            with (dest / "kwik.jar").open("xb") as library:
                library.write(source.read("META-INF/kwik/kwik-0.12.5-prp.jar"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prp", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("replacement", type=Path, nargs="?")
    args = parser.parse_args()
    relink(args.prp, args.dest, args.replacement)
