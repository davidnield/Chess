"""Read complete count-pool publications; missing ranges are errors, never zeros."""
from collections import OrderedDict
import json
from pathlib import Path
import duckdb
import polars as pl
from consumer_keys import PAIR
from .count_pool import SCHEMA, SUMS
from .stages import file_sha
from .verified_files import is_verified, verify_many


def _verify(items):
    try:
        verify_many(items)
    except ValueError as exc:
        raise ValueError("count range hash changed") from exc


def _children(db, frame, columns=None):
    # DuckDB applies the same signed bitwise XOR as the explorer reader.
    if columns is not None and "child_hash" not in columns:
        return frame.select(list(columns))
    db.register("compact_counts",frame.to_arrow())
    try:
        from .keyed_parquet import _owned
        out=pl.from_arrow(_owned(db.execute("SELECT * EXCLUDE(move_xor_lo,move_xor_hi), "
            "struct_pack(lo:=xor(parent_hash.lo,move_xor_lo),hi:=xor(parent_hash.hi,move_xor_hi)) "
            "AS child_hash FROM compact_counts").to_arrow_table()))
    finally:db.unregister("compact_counts")
    return out if columns is None else out.select(list(columns))


class CountPoolReader:
    def __init__(self,path,column):
        if column!="parent_hash":raise ValueError("policy-count pools have parent keys only")
        self.path=Path(path).resolve();self.column=column
        m=json.loads(self.path.read_text())
        parts=m.get("parts",0)
        if (m.get("schema")!=SCHEMA or m.get("complete") is not True or m.get("buckets")!=512
            or m.get("key_bits")!=128 or m.get("min_games")!=1 or parts not in (1,2,4,8,16,32,64)):
            raise ValueError("not a complete uncut count pool")
        expected={(b,r) for b in range(512) for r in range(parts)};self.files={}
        for f in m["files"]:
            key=f["bucket"],f["part"]
            if key not in expected or key in self.files:raise ValueError("duplicate/extra count range")
            if f["file"]!=f"b{key[0]:03d}-r{key[1]:02d}.parquet":raise ValueError("invalid range filename")
            width=(1<<64)//parts;lo=-(1<<63)+key[1]*width
            if (f["low"],f["high"])!=(lo,lo+width-1):raise ValueError("range bounds differ")
            p=self.path.parent/f["file"]
            if not p.is_file() or p.stat().st_size!=f["bytes"]:raise ValueError("missing/changed count range")
            self.files[key]=f
        if set(self.files)!=expected:raise ValueError("incomplete count publication")
        self.parts=parts;self.open=OrderedDict();self.verified={}
        self.stats=dict(queries=0,total_groups=0,selected_groups=0,selected_rows=0,
            selected_compressed_bytes=0,total_compressed_bytes=0,unpruned_queries=0)

    def fetch(self,db,keys,columns=None,native_share=1.0):
        """columns: output columns (default all); child_hash is derived, so asking for it reads the
        move XOR halves in its place."""
        from .keyed_parquet import KeyedParquet, run_parallel, FETCH_THREADS
        read=None
        if columns is not None:
            extra=["parent_hash","move_xor_lo","move_xor_hi"] if "child_hash" in columns else []
            read=list(dict.fromkeys([c for c in columns if c!="child_hash"]+extra))
        grouped={};width=(1<<64)//self.parts
        for k in keys:
            key=(k["lo"]%512,(k["lo"]+(1<<63))//width)
            grouped.setdefault(key,[]).append(k)
        frames=[]
        # Hash the ranges this fetch needs together, once per process (sweep.verified_files).
        need=[]
        for key in grouped:
            f=self.files[key];path=self.path.parent/f["file"];stat=path.stat()
            if stat.st_size!=f["bytes"]:raise ValueError("count range changed")
            if self.verified.get(key)!=(stat.st_size,stat.st_mtime_ns):need.append((path,f["sha256"]))
        _verify(need)
        items=[]
        for key,ks in grouped.items():
            f=self.files[key];path=self.path.parent/f["file"]
            stat=path.stat();fingerprint=(stat.st_size,stat.st_mtime_ns)
            if stat.st_size!=f["bytes"]:raise ValueError("count range changed")
            if self.verified.get(key)!=fingerprint:
                if not is_verified(path,f["sha256"]):_verify([(path,f["sha256"])])
                self.verified[key]=fingerprint
            items.append((key,ks,path))
        if len(items)>1 and FETCH_THREADS>1:
            # independent ranges, one reader and cursor each; joined in range order as below
            def job(item):
                key,ks,path=item
                def run(cursor):
                    reader=KeyedParquet(path,self.column)
                    try:return _children(cursor,reader.fetch(cursor,ks,read,native_share),columns),dict(reader.stats)
                    finally:reader.close()
                return run
            results=run_parallel(db,[job(i) for i in items])
        else:
            results=[]
            for key,ks,path in items:
                if key not in self.open:
                    if len(self.open)>=8:self.open.popitem(last=False)[1].close()
                    self.open[key]=KeyedParquet(path,self.column)
                reader=self.open[key];self.open.move_to_end(key)
                before=dict(reader.stats);frame=reader.fetch(db,ks,read,native_share)
                results.append((_children(db,frame,columns),{n:v-before[n] for n,v in reader.stats.items()}))
        for frame,delta in results:
            for n,v in delta.items():self.stats[n]+=v
            frames.append(frame)
        if frames:return pl.concat(frames)
        empty=pl.DataFrame(schema=dict(parent_hash=PAIR,move_san=pl.String,ply=pl.Int32,
            **{c:pl.Int64 for c in SUMS},child_hash=PAIR))
        return empty if columns is None else empty.select(list(columns))

    def close(self):
        for reader in self.open.values():reader.close()
        self.open.clear()
