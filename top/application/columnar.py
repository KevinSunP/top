import ctypes as ct
import json
import subprocess

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def taxi(workload, files, work, encoder):
    od = workload == "tlc_od_hour"
    columns = ["PULocationID", "tpep_pickup_datetime"]
    if od:
        columns.append("DOLocationID")
    with (work / "codes.bin").open("wb") as out:
        for path in files:
            for batch in pq.ParquetFile(path).iter_batches(batch_size=1 << 19, columns=columns):
                def zone(col):
                    values = np.asarray(pc.fill_null(batch.column(col), -1), dtype=np.int64)
                    return (values + 1).astype(np.uint64)

                ts = batch.column("tpep_pickup_datetime")
                scale = {"s": 1, "ms": 1000, "us": 10**6, "ns": 10**9}[ts.type.unit] * 3600
                epoch = pc.fill_null(ts.cast(pa.int64()), 0).to_numpy()
                hours = np.asarray(epoch // scale + 2**31, dtype=np.uint64)
                if ts.null_count:
                    hours[ts.is_null().to_numpy(zero_copy_only=False)] = 0
                codes = (zone("PULocationID") << 48) | hours
                if od:
                    codes |= zone("DOLocationID") << 32
                codes.tofile(out)
    subprocess.run([encoder, "encode", workload, work], check=True)


def clickbench(workload, path, work, library):
    lib = ct.CDLL(str(library))
    ptr = ct.c_void_p
    lib.hits_open.argtypes = [ct.c_char_p]
    lib.hits_open.restype = ptr
    lib.hits_urls.argtypes = [ptr, ptr, ptr, ct.c_size_t]
    lib.hits_users.argtypes = [ptr, ptr, ct.c_size_t]
    lib.hits_finish.argtypes = [ptr, ct.c_int, ct.c_int, ct.c_int]
    lib.hits_close.argtypes = [ptr]
    for function in (lib.hits_urls, lib.hits_users, lib.hits_finish, lib.hits_close):
        function.restype = None
    url = workload == "clickbench_pageviews"
    user_hits = workload == "clickbench_user_hits"
    unsigned = False
    state = lib.hits_open(bytes(work))
    try:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=1 << 18, columns=["URL" if url else "UserID"]):
            values = batch.column(0)
            if pa.types.is_dictionary(values.type):
                values = values.dictionary_decode()
            if values.null_count:
                raise ValueError("ClickBench keys must be non-null")
            if url:
                if pa.types.is_large_string(values.type) or pa.types.is_large_binary(values.type):
                    values = values.cast(pa.binary())
                offsets, data = values.buffers()[1:]
                lib.hits_urls(state, offsets.address + 4 * values.offset, data.address, len(values))
            else:
                unsigned = pa.types.is_unsigned_integer(values.type)
                users = values.to_numpy().astype("<u8" if unsigned else "<i8", copy=False)
                lib.hits_users(state, users.ctypes.data, len(users))
        lib.hits_finish(state, url, user_hits, unsigned)
        if user_hits:
            (work / "user-dtype").write_text("<u8" if unsigned else "<i8")
    finally:
        lib.hits_close(state)


def decode_click(workload, work, source):
    rows = np.fromfile(work / "selected.bin", dtype="<i4").reshape(-1, 2)
    answer = []
    if len(rows) and workload == "clickbench_user_hits":
        users = np.memmap(work / "dictionary.i64", dtype=(work / "user-dtype").read_text(), mode="r")
        answer = [[int(users[i]), int(n)] for i, n in rows]
    elif len(rows):
        ids = np.memmap(work / "dictionary.rows", dtype="<i4", mode="r")
        needed = {int(ids[i]) for i, _ in rows}
        parquet = pq.ParquetFile(source)
        found = {}
        start = 0
        for group in range(parquet.num_row_groups):
            end = start + parquet.metadata.row_group(group).num_rows
            selected = [idx for idx in needed if start <= idx < end]
            if selected:
                urls = parquet.read_row_group(group, columns=["URL"]).column(0)
                for idx in selected:
                    value = urls[idx - start].as_py()
                    found[idx] = value.decode("utf8") if isinstance(value, bytes) else value
            if len(found) == len(needed):
                break
            start = end
        answer = [[found[int(ids[i])], int(n)] for i, n in rows]
    (work / "answer").write_text(json.dumps(answer, ensure_ascii=False, separators=(",", ":")) + "\n")


def priority(workload, source, work):
    import duckdb
    orders = sorted(str(p) for p in source.glob("orders*.parquet"))
    lineitem = sorted(str(p) for p in source.glob("lineitem*.parquet"))
    if not orders or not lineitem:
        raise ValueError("TPC-H Q4 and Q12 require orders and lineitem Parquet tables")
    if workload == "tpch_q4":
        query = """SELECT CAST(substr(o_orderpriority, 1, 1) AS INTEGER) - 1 AS id
                   FROM read_parquet(?) o JOIN read_parquet(?) l ON o_orderkey = l_orderkey
                   WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01'
                     AND l_commitdate < l_receiptdate
                   GROUP BY o_orderkey, o_orderpriority ORDER BY o_orderkey"""
    else:
        query = """SELECT 2 * (l_shipmode = 'SHIP')::INTEGER
                          + (o_orderpriority IN ('1-URGENT', '2-HIGH'))::INTEGER AS id
                   FROM read_parquet(?) o JOIN read_parquet(?) l ON o_orderkey = l_orderkey
                   WHERE l_shipmode IN ('MAIL', 'SHIP') AND l_shipdate < l_commitdate
                     AND l_commitdate < l_receiptdate AND l_receiptdate >= DATE '1994-01-01'
                     AND l_receiptdate < DATE '1995-01-01' ORDER BY l_orderkey, l_linenumber"""
    with duckdb.connect() as db, (work / "input.bin").open("wb") as out:
        for batch in db.execute(query, [orders, lineitem]).fetch_record_batch(1 << 18):
            pairs = np.ones((len(batch), 2), dtype="<i4")
            pairs[:, 0] = batch.column(0).to_numpy()
            pairs.tofile(out)
