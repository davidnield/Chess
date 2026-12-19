"""Extract only the slower component. Original edges already contain the full online totals."""
import duckdb, numpy as np, pyarrow as pa, time, sys, os, psutil
from pathlib import Path
from task import read,write,say
psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
D=Path(sys.argv[1])
base=Path(os.environ['CHESS_CLOCK_BASE'])
out=D/'clocks';out.mkdir(exist_ok=True)
db=duckdb.connect(config={'threads':2,'memory_limit':'4GB','preserve_insertion_order':'false','temp_directory':str(out/'tmp')})
for c in 'wb':
 while not (D/(c+'-keys')/'done.json').is_file():time.sleep(2)
time0=time.monotonic()
for j in range(512):
 fn=out/f'{j:03}.tsv'
 if fn.is_file():continue
 if (D/'pause').exists() or psutil.virtual_memory().available<10*2**30:raise RuntimeError('resource guard')
 ids=[];los=[];his=[]
 for i,c in enumerate('wb'):
  a=np.fromfile(D/(c+'-keys')/f'{j:03}.bin',dtype=[('lo','<i8'),('hi','<i8'),('id','<u4')])
  ids.append(a['id'].copy()+np.uint32(i<<30));los.append(a['lo']);his.append(a['hi'])
 keys=pa.table({'lo':np.concatenate(los),'hi':np.concatenate(his),'idx':np.concatenate(ids)})
 db.register('wanted',keys)
 files=[(base/'ps'/('event='+e)/('elo_band='+str(v))/f'bkt{j:03}.parquet').as_posix() for e in ['Rapid','Classical'] for v in [1800,2000,2200,2500]]
 tmp=fn.with_suffix('.part')
 db.execute("""copy (select idx,move_san,sum(total) from read_parquet(?,hive_partitioning=false) join wanted on parent_hash=lo and parent_hash_hi=hi where ply<=30 group by 1,2) to '"""+tmp.as_posix()+"""' (format csv,header false,delimiter '\t')""",[files])
 tmp.replace(fn);db.unregister('wanted')
 if j<4 or j%12==11:say(j+1,keys.num_rows,fn.stat().st_size,round(time.monotonic()-time0,1))
write(out/'done.json',dict(buckets=512,first=201301,last=202607,source=str(base),clocks=['Rapid','Classical']))
