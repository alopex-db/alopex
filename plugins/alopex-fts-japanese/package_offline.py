"""Package the native Japanese analyzer and its compiled IPADIC for offline use."""
import argparse
from pathlib import Path
import tarfile

DICTIONARY_FILES = (
    "char_def.bin", "dict.da", "dict.vals", "dict.words", "dict.wordsidx",
    "matrix.mtx", "unk.bin",
)


def package(library: Path, dictionary: Path, archive_path: Path) -> None:
    root = Path(__file__).resolve().parent
    entries = [(library, library.name), (root / "licenses/IPADIC-COPYING", "licenses/IPADIC-COPYING"),
               (root / "licenses/Lindera-MIT", "licenses/Lindera-MIT"),
               (root.parents[1] / "LICENSE", "licenses/Apache-2.0")]
    entries.extend((dictionary / name, f"ipadic/{name}") for name in DICTIONARY_FILES)
    for source, _ in entries:
        if not source.is_file():
            raise FileNotFoundError(f"missing input: {source}")
    with archive_path.open("xb") as output:
        try:
            with tarfile.open(mode="w:gz", fileobj=output, dereference=True) as archive:
                for source, name in entries:
                    archive.add(source, arcname=name, recursive=False)
        except BaseException:
            output.close()
            archive_path.unlink()
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("dictionary", type=Path)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    try:
        package(args.library, args.dictionary, args.archive)
    except FileNotFoundError as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
