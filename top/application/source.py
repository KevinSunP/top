import array
import json
from pathlib import Path
import subprocess
import sys

BUILD = Path(__file__).resolve().parent.parent / "build"
PRIORITIES = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"]


def prepare(workload, source, work):
    layout = {}
    if workload.startswith(("clickbench_", "tlc_")) or workload in ("tpch_q4", "tpch_q12"):
        import columnar
        if workload.startswith("clickbench_"):
            columnar.clickbench(workload, source, work, BUILD / "hits.so")
        elif workload.startswith("tlc_"):
            files = sorted(source.glob("*.parquet")) if source.is_dir() else [source]
            if not files:
                raise ValueError("No TLC Parquet files in " + str(source))
            columnar.taxi(workload, files, work, BUILD / "taxi")
        else:
            columnar.priority(workload, source, work)
    else:
        subprocess.run([BUILD / "text", "pre", workload, source, work], check=True)
    width = 4 if workload == "wordcount" or workload.startswith("clickbench_") else 8
    size = (work / "input.bin").stat().st_size
    rows, remainder = divmod(size, width)
    if remainder:
        raise ValueError("Incomplete input record")
    if workload == "wordcount":
        sizes = list(map(int, (work / "sizes").read_text().split()))
        with (work / "dictionary.txt").open("rb") as words:
            layout["vocabulary_size"] = int(subprocess.check_output(["wc", "-l"], stdin=words))
    elif workload.startswith("clickbench_"):
        sizes = [rows // 32 + int(p < rows % 32) for p in range(32)]
    else:
        sizes = [rows * (p + 1) // 32 - rows * p // 32 for p in range(32)]
    if workload == "tpch_q13":
        layout["customers"] = int((work / "customers").read_text())
    if len(sizes) != 32 or sum(sizes) != rows:
        raise ValueError("Mapper record counts differ from the encoded input")
    (work / "layout.json").write_text(json.dumps(dict(layout, rows=sizes)))


def decode(workload, source, work):
    if workload in ("wordcount", "tpch_q18"):
        subprocess.run([BUILD / "text", "post", workload, source, work], check=True)
    elif workload.startswith("tlc_"):
        subprocess.run([BUILD / "taxi", "decode", workload, work], check=True)
    elif workload.startswith("clickbench_"):
        import columnar
        columnar.decode_click(workload, work, source)
    else:
        values = array.array("i")
        values.frombytes((work / "selected.bin").read_bytes())
        if sys.byteorder != "little":
            values.byteswap()
        counts = dict(zip(values[::2], values[1::2]))
        if workload == "tpch_q4":
            rows = [(PRIORITIES[key], n) for key, n in sorted(counts.items())]
        elif workload == "tpch_q12":
            rows = [(mode, counts.get(i + 1, 0), counts.get(i, 0))
                    for i, mode in ((0, "MAIL"), (2, "SHIP")) if i in counts or i + 1 in counts]
        elif workload == "h2o_q1":
            rows = [(f"id{key + 1:03d}", n) for key, n in sorted(counts.items())]
        else:
            rows = [(f"id{key // 100 + 1:03d}", f"id{key % 100 + 1:03d}", n)
                    for key, n in sorted(counts.items())]
        with (work / "answer").open("w") as output:
            for row in rows:
                output.write(json.dumps(row, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    action, name, path, directory = sys.argv[1:]
    {"pre": prepare, "post": decode}[action](name, Path(path), Path(directory))
