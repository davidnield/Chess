"""Exact full-key lookup with conservative Parquet row-group pruning.

Uses the signed low-half min/max metadata only to exclude impossible groups.
Missing statistics always retain a group. The final join compares both halves;
a low-half collision cannot return another board. No new large index is built.
"""
from bisect import bisect_left
from pathlib import Path
import pyarrow.parquet as pq
import polars as pl
from consumer_keys import PAIR

FETCH_THREADS = int(__import__("os").environ.get("CHESS_FETCH_THREADS", "8"))


# One DuckDB database slows with every parquet file it reads: 32-bucket batches of the weak count pool
# (256 range files) took 10, 14, 19, 26, 35, 46 s in a row on one connection and 10 s each on a new one
# (28 Nov 2026). run_parallel therefore reads at most this many files per database.
FILES_PER_DATABASE = 256


def fresh_database(db):
    """A new in-memory DuckDB database with `db`'s threads, memory limit and temp directory."""
    import duckdb
    threads, memory, temp = db.execute("SELECT current_setting('threads'), current_setting('memory_limit'), "
                                       "current_setting('temp_directory')").fetchone()
    fresh = duckdb.connect()
    fresh.execute(f"SET threads={int(threads)}; SET memory_limit='{memory}'")
    if temp:
        fresh.execute(f"SET temp_directory='{temp}'")
    return fresh


def run_parallel(db, jobs, threads=None):
    """Run ``job(cursor)`` for each job on up to ``CHESS_FETCH_THREADS`` threads, each on its own DuckDB
    cursor, and return the results in job order. A pool reader fetches its buckets this way: each bucket's
    read is independent, and joining them in bucket order makes the result identical to the one-at-a-time
    loop (27 Nov 2026: a pilot level read ~200 of 365 row groups in every one of 512 buckets, ~30 min per
    source per level on one core). The cursors belong to a new database with `db`'s settings, renewed every
    FILES_PER_DATABASE jobs (see above); one thread runs the jobs on `db` itself, as before."""
    from concurrent.futures import ThreadPoolExecutor
    n = max(1, min(threads or FETCH_THREADS, len(jobs)))
    if n == 1:
        return [job(db) for job in jobs]
    results = []
    for start in range(0, len(jobs), FILES_PER_DATABASE):
        group = jobs[start:start + FILES_PER_DATABASE]
        base = fresh_database(db)
        def one(job, base=base):
            cursor = base.cursor()
            try:
                return job(cursor)
            finally:
                cursor.close()
        try:
            with ThreadPoolExecutor(min(n, len(group))) as ex:
                results.extend(ex.map(one, group))
        finally:
            base.close()
    return results


def _owned(table):
    """Copy a DuckDB result into buffers it owns. Without this a few fetched rows keep alive the whole
    input batches they were scanned from (DuckDB references their strings without copying): ~100 MB
    per pool bucket, which took a pilot build's collection to 157 GB of commit (27 Nov 2026)."""
    import numpy as np
    import pyarrow as pa
    return table.take(pa.array(np.arange(table.num_rows, dtype=np.int64)))


class KeyedParquet:
    def __init__(self,path,column):
        self.path=str(Path(path).resolve());self.column=column
        self.partitioned=None
        if Path(path).suffix==".json":
            import json
            from .partitioned_pool import SCHEMA
            if json.loads(Path(path).read_text()).get("schema")==SCHEMA:
                from .partitioned_pool_reader import PartitionedPoolReader
                self.partitioned=PartitionedPoolReader(path,column)
            else:
                from .count_pool_reader import CountPoolReader
                self.partitioned=CountPoolReader(path,column)
            self.stats=self.partitioned.stats
            return
        self.reader=pq.ParquetFile(self.path)
        if pl.read_parquet_schema(self.path)[column]!=PAIR:
            self.reader.close();raise ValueError(f"expected full struct keys: {self.path}")
        meta=self.reader.metadata
        self.groups=[]
        for i in range(meta.num_row_groups):
            group=meta.row_group(i);bounds=None
            for j in range(group.num_columns):
                c=group.column(j)
                if c.path_in_schema==column+".lo":
                    s=c.statistics
                    if s is not None and s.has_min_max: bounds=(s.min,s.max)
                    break
            self.groups.append((bounds,group.num_rows,
                                sum(group.column(j).total_compressed_size for j in range(group.num_columns))))
        self.stats=dict(queries=0,total_groups=0,selected_groups=0,selected_rows=0,
                        selected_compressed_bytes=0,total_compressed_bytes=0,unpruned_queries=0)

    def select_groups(self,keys):
        lows=sorted({int(k["lo"]) for k in keys})
        if not lows:return []
        result=[]
        for i,(bounds,_,_) in enumerate(self.groups):
            if bounds is None:
                result.append(i);continue
            low,high=bounds;j=bisect_left(lows,low)
            if j<len(lows) and lows[j]<=high:result.append(i)
        return result

    def fetch(self,db,keys,columns=None,native_share=1.0):
        """Rows whose key column is one of `keys`. columns: the output columns (default every column,
        as before); the key column need not be among them. native_share: read the whole file with
        DuckDB's own reader once at least this share of its row groups is selected, instead of
        streaming the selected groups through Python batches (one thread at a time under the GIL; the
        semi join is the same, so the same rows). 1.0, the default, keeps the native reader for
        requests that select every group, as before."""
        if self.partitioned is not None:
            return self.partitioned.fetch(db,keys,columns=columns,native_share=native_share)
        keys=list(keys);groups=self.select_groups(keys)
        self.stats["queries"]+=1;self.stats["total_groups"]+=len(self.groups)
        self.stats["selected_groups"]+=len(groups)
        self.stats["selected_rows"]+=sum(self.groups[i][1] for i in groups)
        self.stats["selected_compressed_bytes"]+=sum(self.groups[i][2] for i in groups)
        self.stats["total_compressed_bytes"]+=sum(g[2] for g in self.groups)
        out="s.*" if columns is None else ", ".join(f"s.{c}" for c in columns)
        if not groups:
            empty=self.reader.schema_arrow.empty_table()
            return pl.from_arrow(empty if columns is None else empty.select(list(columns)))
        db.register("selective_keys",pl.DataFrame({"h":keys},schema={"h":PAIR}).to_arrow())
        batch=None
        try:
            if len(groups)>=native_share*len(self.groups):
                # For tiny files or broad requests the native reader avoids Arrow overhead.
                self.stats["unpruned_queries"]+=1
                return pl.from_arrow(_owned(db.execute(f"SELECT {out} FROM read_parquet(?) s "
                     f"SEMI JOIN selective_keys k ON s.{self.column}=k.h",[self.path]).to_arrow_table()))
            import pyarrow as pa
            read=None if columns is None else list(dict.fromkeys([self.column,*columns]))
            schema=self.reader.schema_arrow if read is None else pa.schema([self.reader.schema_arrow.field(c) for c in read])
            batch=pa.RecordBatchReader.from_batches(schema,
                     self.reader.iter_batches(batch_size=65536,row_groups=groups,columns=read,use_threads=False))
            db.register("selective_rows",batch)
            return pl.from_arrow(_owned(db.execute(f"SELECT {out} FROM selective_rows s "
                     f"SEMI JOIN selective_keys k ON s.{self.column}=k.h").to_arrow_table()))
        finally:
            if batch is not None:db.unregister("selective_rows");batch.close()
            db.unregister("selective_keys")

    def close(self):
        if self.partitioned is not None:self.partitioned.close()
        else:self.reader.close()
