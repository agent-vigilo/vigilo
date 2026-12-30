"""Check the extracted CLI and an isolated Rust consumer against frozen inputs."""
import gzip
import io
import json
from pathlib import Path
import shutil
import subprocess
import tarfile


def standalone_archives(source, directory):
    """Build portable archives independently of the encoder being checked."""
    corpus = source / "fixtures/examples/evaluator-publication-id/vectors.json"
    vectors = json.loads(corpus.read_bytes())
    rows = vectors["valid"]
    if len(rows) != 28 or len({row["publication_id"] for row in rows}) != 24:
        raise ValueError("unexpected publication identity corpus")
    for index, row in enumerate(rows):
        # The companion frame is checked by the packaged library. Verification
        # of a standalone archive cannot supply its external case objects.
        if row["case"] == "companion":
            continue
        path = directory / f"sample {index}.tar.gz"
        members = {"Vigilo.toml": row["manifest"].encode(),
                   "evaluator.wasm": bytes.fromhex(row.get("wasm_hex", vectors["wasm_hex"]))}
        members.update({name: text.encode() for name, text in row.get("files", {}).items()})
        with (path.open("wb") as output,
              gzip.GzipFile(filename="", mode="wb", fileobj=output, mtime=0, compresslevel=0) as stream,
              tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as archive):
            for name, content in members.items():
                member = tarfile.TarInfo(name)
                member.size = len(content)
                archive.addfile(member, io.BytesIO(content))
        yield row, path


def qualify(root, source, target, binary):
    """Resolve the consumer's relative dependency exclusively inside the extraction."""
    fixture = Path("tests/fixtures/library-consumer")
    consumer = source / fixture
    consumer.mkdir(parents=True)
    shutil.copytree(root / "vigilo" / fixture / "src", consumer / "src")
    shutil.copyfile(root / "vigilo" / fixture / "Cargo.toml", consumer / "Cargo.toml")
    shutil.copyfile(source / "Cargo.lock", consumer / "Cargo.lock")
    inputs = source.parent / "identity inputs"
    inputs.mkdir()
    examples = list(standalone_archives(source, inputs))
    if len(examples) != 27:
        raise ValueError("expected 27 standalone publication identity examples")
    result = subprocess.run(
        ["cargo", "run", "--offline", "--target-dir", str(target), "--", "publication-ids",
         *(str(path) for _, path in examples)],
        cwd=consumer, check=True, stdout=subprocess.PIPE, text=True,
    )
    for (row, path), line in zip(examples, result.stdout.splitlines(), strict=True):
        pin, digest = line.split()
        result = subprocess.run(
            [str(binary), "-q", "evaluator", "verify", str(path)], cwd=inputs,
            check=True, stdout=subprocess.PIPE, timeout=30,
        )
        data = json.loads(result.stdout)["data"]
        if not (pin == data["publication_id"] == row["publication_id"]
                and digest == data["archive_blake3"] and data["signature_verified"] is False):
            raise ValueError(f"packaged publication identity mismatch for {row['case']}")
    print(f"verified {len(examples)} packaged CLI and independent consumer identities")
