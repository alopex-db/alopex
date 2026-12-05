"""Package the native Japanese analyzer and its compiled IPADIC for offline use."""
import argparse
from pathlib import Path
import tarfile

DICTIONARY_FILES = (
    "char_def.bin", "dict.da", "dict.vals", "dict.words", "dict.wordsidx",
    "matrix.mtx", "unk.bin",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("dictionary", type=Path)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    entries = [(args.library, args.library.name), (root / "licenses/IPADIC-COPYING", "licenses/IPADIC-COPYING"),
               (root.parents[1] / "LICENSE", "licenses/Apache-2.0")]
    entries.extend((args.dictionary / name, f"ipadic/{name}") for name in DICTIONARY_FILES)
    for source, _ in entries:
        if not source.is_file():
            parser.error(f"missing input: {source}")
    with args.archive.open("xb") as output:
        try:
            with tarfile.open(mode="w:gz", fileobj=output, dereference=True) as archive:
                for source, name in entries:
                    archive.add(source, arcname=name, recursive=False)
        except BaseException:
            output.close()
            args.archive.unlink()
            raise


if __name__ == "__main__":
    main()
