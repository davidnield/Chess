"""Local data paths, pinned Rust dependencies and resource-limited execution."""
from pathlib import Path
import hashlib, json, subprocess, time, psutil, os, ctypes, shutil, csv
D = Path(os.environ['JOINT_RUN']).resolve()
os.chdir(D)
W = Path(os.environ.get('JOINT_INPUTS', D / 'inputs'))
N = W
for k in ['OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS', 'MKL_NUM_THREADS', 'POLARS_MAX_THREADS', 'CARGO_BUILD_JOBS', 'RAYON_NUM_THREADS']:
    os.environ[k] = '1'
os.environ.update(SPLIT_LIST='[]', PYTHONHASHSEED='0')
psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)

def digest(f):
    with Path(f).open('rb') as h:
        return hashlib.file_digest(h, 'sha256').hexdigest()

def read(f):
    return json.loads(Path(f).read_bytes())

def write(f, obj):
    p = Path(f)
    p.parent.mkdir(exist_ok=True, parents=True)
    tmp = p.with_suffix(p.suffix + '.part')
    tmp.write_text(json.dumps(obj, indent=1, allow_nan=False), encoding='utf8')
    tmp.replace(p)

def save(f, rows):
    with Path(f).open('w', encoding='utf8', newline='') as h:
        w = csv.DictWriter(h, fieldnames=list(dict.fromkeys((k for r in rows for k in r))))
        w.writeheader()
        w.writerows(rows)

def say(*x):
    print(time.strftime('%H:%M:%S'), *x, flush=True)

def headroom():

    class C(ctypes.Structure):
        _fields_ = [('cb', ctypes.c_uint32), ('total', ctypes.c_size_t), ('limit', ctypes.c_size_t), ('unused', ctypes.c_size_t * 16)]
    m = C()
    if not ctypes.windll.psapi.GetPerformanceInfo(ctypes.byref(m), ctypes.sizeof(m)):
        raise OSError
    return (m.limit - m.total) / 262144

def private_gib(proc):
    # A Windows venv launcher is a small proxy. Count its interpreter and
    # workers or the process-specific limit will see only the launcher.
    family = [proc, *proc.children(recursive=True)]
    total = 0
    for process in family:
        try:
            total += process.memory_info().private
        except psutil.NoSuchProcess:
            continue
    return total / 2 ** 30

def run(cmd, nt=1, cap=45, log=None, overrides=None, **kw):
    h = open(log, 'w') if log else None
    t = time.monotonic()
    mem = 0.0
    free = headroom()
    with subprocess.Popen(list(map(str, cmd)), env=os.environ | (overrides or {}) | dict(RAYON_NUM_THREADS=str(nt)), creationflags=subprocess.CREATE_NO_WINDOW | subprocess.BELOW_NORMAL_PRIORITY_CLASS, stdout=h, stderr=subprocess.STDOUT if h else None, **kw) as p:
        proc = psutil.Process(p.pid)
        try:
            while p.poll() is None:
                try:
                    mem = max(mem, private_gib(proc))
                except psutil.NoSuchProcess:
                    break
                free = min(free, headroom())
                if (D / 'pause').exists() or (free < 12) or (mem > cap) or (shutil.disk_usage(D).free < 5 * 2 ** 30) or Path('pause').exists():
                    raise RuntimeError(('resource guard', free, mem))
                time.sleep(0.65)
        finally:
            if p.poll() is None:
                # Freeze the list while the launcher still owns its children.
                try:
                    family = proc.children(recursive=True)
                except psutil.NoSuchProcess:
                    family = []
                for child in reversed(family):
                    try:
                        child.kill()
                    except psutil.NoSuchProcess:
                        pass
                p.kill()
            p.wait()
            if h:
                h.close()
        if p.returncode:
            raise RuntimeError((cmd, p.returncode, Path(log).read_text(errors='replace')[-850:] if log else ''))
        if log:
            write(log + '.stats', dict(args=list(map(str, cmd)), maxGiB=mem, freeGiB=free, seconds=time.monotonic() - t, threads=nt))

def build(name, test=False):
    target = Path(os.environ.get('JOINT_RUST_TARGET', N / 'target/release'))
    deps = target / 'deps'
    cmd = ['rustc', '--edition', '2021', '-C', 'opt-level=3', '-C', 'codegen-units=1', '-C', 'target-cpu=native', '-C', 'link-arg=/threads:1', '-L', f'dependency={deps}', '-L', 'native=' + str(next((target / 'build').glob('zstd-*/out/zstd.lib')).parent)]
    for k in ['builder', 'keyed_store', 'arrow', 'rayon', 'serde_json', 'chess_core', 'book_builder_rs', 'anyhow', 'memmap2', 'zstd']:
        lib, = deps.glob('lib' + k + ('-*.rlib' if k != 'book_builder_rs' else '.rlib'))
        cmd += ['--extern', f'{k}={lib}']
    run(cmd + (['--test'] if test else []) + [name + '.rs', '-o', name + ('_test' if test else '') + '.exe'], log=name + ('-test-build.log' if test else '-build.log'))
(D / 'tmp').mkdir(exist_ok=True)
os.environ.update(TEMP=str(D / 'tmp'), TMP=str(D / 'tmp'))
