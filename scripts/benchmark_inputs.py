"""Generate repeatable inputs near the documented file size limits."""
import argparse
import random
from pathlib import Path

from openpyxl import Workbook


def csv_file(path):
    target = 100 * 1024**2
    rng = random.Random(24)
    with path.open("xb") as output:
        output.write(b"order_id,amount,description\n")
        index = 0
        while True:
            prefix = f"{index:08},12.34,".encode()
            row = prefix + rng.randbytes(384).hex().encode() + b"\n"
            remaining = target - output.tell()
            if remaining < 2 * len(row) + len(prefix):
                output.write(prefix + b"a" * (remaining - len(prefix) - 1) + b"\n")
                break
            output.write(row * 2)
            index += 1


def xlsx_file(path):
    target = 20 * 1024**2
    count = 43_000
    for _ in range(4):
        rng = random.Random(18)
        with path.open("xb") as stream:
            book = Workbook(write_only=True)
            main = book.create_sheet("Orders")
            main.append(["order_id", "amount", "description"])
            for index in range(count):
                description = rng.randbytes(384).hex()
                main.append([f"{index:08}", 12.34, description])
            book.create_sheet("Notes").append(["generated benchmark input"])
            book.save(stream)
            book.close()
        measured = path.stat().st_size
        if target * 0.98 <= measured <= target:
            return
        path.unlink()
        count = int(count * target * 0.99 / measured)
    raise RuntimeError("Could not create an XLSX within the size target")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path, help="a new directory for the input files")
    directory = parser.parse_args().directory
    directory.mkdir(parents=True)
    for name, generator in (("orders-100m.csv", csv_file), ("orders-20m.xlsx", xlsx_file)):
        path = directory / name
        generator(path)
        print(f"{path.name} {path.stat().st_size} bytes", flush=True)
