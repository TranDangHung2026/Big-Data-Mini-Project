#!/usr/bin/env python3
"""Install missing declared packages into this Python, then probe imports in a fresh process.
No venv/source/build folders are created. Logs and reports go directly to results/.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode=True
from runtime_text import configure_utf8
configure_utf8()
import argparse, importlib.metadata as metadata, json, math, os, re, subprocess, tempfile
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

MODULES={'numpy':'numpy','pandas':'pandas','scipy':'scipy','matplotlib':'matplotlib',
         'ipykernel':'ipykernel','shapely':'shapely','pyproj':'pyproj',
         'tzdata':'tzdata','packaging':'packaging','psutil':'psutil'}


def child_env():
    env=os.environ.copy()
    env.update(PYTHONDONTWRITEBYTECODE='1',PYTHONUTF8='1',PYTHONIOENCODING='utf-8',
               PIP_DISABLE_PIP_VERSION_CHECK='1',PIP_NO_INPUT='1',PROJ_NETWORK='OFF')
    return env


class PythonCommandError(RuntimeError):
    """A failed child process; preserves its exit code and the complete log path."""
    def __init__(self, returncode, log_path, details):
        self.returncode = int(returncode)
        self.log_path = Path(log_path)
        super().__init__(f'Lệnh thất bại (exit={self.returncode}). Xem {self.log_path}\n{details}')



def _failure_excerpt_from_log(log_path, *, max_lines=120, max_chars=16000):
    """Bounded diagnostic ONLY; never changes an exit code or test outcome.

    Read this command's closed log. Preserve unittest ERROR/FAIL blocks even
    when they fall outside the head/tail, and place them before successful tests.
    Complete bytes remain in the log. Do not use this text to infer a PASS.
    """
    if type(max_lines) is not int or max_lines < 1 or type(max_chars) is not int or max_chars < 1:
        raise ValueError('Positive integer diagnostic limits required')
    selected=[]; chars=0; active=False; truncated=False
    try:
        with Path(log_path).open(encoding='utf-8',errors='replace') as source:
            for line in source:
                if re.match(r'^(?:ERROR|FAIL):\s+\S',line) or line.startswith('Traceback (most recent call last):'):
                    active=True
                elif active and (line.startswith('='*10) or re.match(r'^Ran \d+ tests? in ',line)):
                    active=False
                if not active:
                    continue
                if len(selected)>=max_lines or chars>=max_chars:
                    truncated=True; break
                fragment=line[:max_chars-chars]
                selected.append(fragment);chars+=len(fragment)
                if len(fragment)<len(line):
                    truncated=True; break
    except OSError:
        # The existing head/tail still explains failures if log reading fails.
        return ''
    text=''.join(selected).rstrip()
    if truncated:
        text+='\n[Trích lỗi được giới hạn; nội dung đầy đủ ở tệp log.]'
    return text


def run_python_checked(root, arguments, log_name, *, echo=True):
    """Pipe combined UTF-8 output into notebook/log, and STOP on a nonzero exit."""
    root=Path(root).resolve(); results=root/'results'
    if not results.is_dir(): raise FileNotFoundError('Thiếu results/ trong project.')
    if Path(log_name).name!=log_name: raise ValueError('Log phải là tên tệp cùng cấp trong results/.')
    if results.is_symlink() or (results/log_name).is_symlink(): raise ValueError('Symlink output is forbidden')
    args=[sys.executable,'-B','-X','utf8','-u',*map(str,arguments)]
    tail=deque(maxlen=70); head=[]; line_count=0; log_path=results/log_name
    with log_path.open('w',encoding='utf-8') as log:
        log.write('Python: '+sys.executable+'\nCommand: '+subprocess.list2cmdline(args)+'\n');log.flush()
        kwargs={'start_new_session':True} if os.name!='nt' else {}
        with subprocess.Popen(args,cwd=root,env=child_env(),stdin=subprocess.DEVNULL,
                 stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,encoding='utf-8',errors='replace',bufsize=1,**kwargs) as proc:
            try:
                for line in proc.stdout:
                    if len(head) < 30: head.append(line)
                    line_count += 1
                    tail.append(line);log.write(line);log.flush()
                    if echo: print(line,end='',flush=True)
                rc=proc.wait()
            except BaseException:
                if os.name=='nt':
                    subprocess.run(['taskkill','/PID',str(proc.pid),'/T','/F'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=False)
                else:
                    import signal
                    try: os.killpg(proc.pid,signal.SIGTERM)
                    except ProcessLookupError: pass
                if proc.poll() is None:proc.kill()
                proc.wait();raise
        log.write(f'\nExit code: {rc}\n')
    if rc:
        if line_count > 70:
            details = ("ĐẦU LOG (giữ trạng thái/nguyên nhân):\n" + ''.join(head)
                       + "\n... Xem tệp log để đọc đầy đủ ...\nCUỐI LOG:\n" + ''.join(tail))
        else:
            details = ''.join(tail)
        failure_excerpt = _failure_excerpt_from_log(log_path)
        if failure_excerpt:
            details = 'CHI TIẾT LỖI (đưa lên trước để không bị ẩn):\n' + failure_excerpt + '\n\n' + details
        raise PythonCommandError(rc, log_path, details)
    return log_path


PREFLIGHT_UI_VERSION = 'R19.0-FrozenFormalProtocol'
MAINTENANCE_PATCH = 'R18.0.1-IndependentDeadlineGuard'


def preflight_from_log(log_path: Path | str, returncode: int) -> dict:
    """Parse only THIS command's log, never a potentially stale JSON report.

    Exit 2 is acceptable only with a complete, consistent BLOCKED_ENVIRONMENT
    report. argparse failures and arbitrary exit-2 commands remain failures.
    This function does not reclassify resource measurements or alter policy.
    """
    if type(returncode) is not int or returncode not in (0, 2):
        raise ValueError('Preflight failed with an unexpected exit code')
    path = Path(log_path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 2 * 1024**2:
        raise ValueError('Missing, linked or oversized preflight log')
    text = path.read_text(encoding='utf-8-sig')
    if not text.rstrip().endswith(f'Exit code: {returncode}'):
        raise ValueError('Incomplete log or return-code mismatch')
    reports = []
    decoder = json.JSONDecoder()
    for match in re.finditer(r'(?m)^\{', text):
        try:
            item, _ = decoder.raw_decode(text[match.start():])
        except json.JSONDecodeError:
            continue
        if isinstance(item, dict) and {'status', 'admitted', 'issues'}.issubset(item):
            reports.append(item)
    if len(reports) != 1:
        raise ValueError('Expected exactly one complete resource-admission report')
    report = reports[0]
    if not isinstance(report.get('version'), str) or not report['version'].endswith('-resource-admission'):
        raise ValueError('Not a resource-admission report')
    admitted = report['admitted']
    issues = report['issues']
    if type(admitted) is not bool or not isinstance(issues, list):
        raise ValueError('Invalid admitted/issues fields')
    if any(not isinstance(x, str) or not x.strip() for x in issues):
        raise ValueError('Invalid preflight issue code')
    expected_status = 'READY_FOR_BENCHMARK' if admitted else 'BLOCKED_ENVIRONMENT'
    if (report['status'] != expected_status or returncode != (0 if admitted else 2)
            or bool(issues) == admitted):
        raise ValueError('Inconsistent preflight status, issues or exit code')
    if type(report.get('samples')) is not int or report['samples'] < 1:
        raise ValueError('Missing preflight sample count')
    if not isinstance(report.get('thresholds'), dict):
        raise ValueError('Missing preflight thresholds')
    for key in ('cpu_median_pct', 'minimum_available_gib', 'required_available_gib'):
        if key not in report:
            raise ValueError('Missing preflight metric: ' + key)
        value = report[key]
        if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or value < 0):
            raise ValueError('Invalid preflight metric: ' + key)
    return report


def run_benchmark_preflight(root: Path | str, log_name: str = 'benchmark_entry_check.log') -> dict:
    """One explicit preflight, with a normal blocked result instead of a crash.

    Does not start Spark, run self-tests, change thresholds, wait, or retry.
    All other failures still raise. The CLI itself continues to return exit 2
    when blocked; only this notebook-facing adapter distinguishes that state.
    """
    root = Path(root).resolve()
    try:
        path = run_python_checked(root, [str(root/'run_project.py'), '--benchmark-preflight',
                                        '--project', str(root)], log_name, echo=False)
    except PythonCommandError as exc:
        if exc.returncode != 2:
            raise
        try:
            return preflight_from_log(exc.log_path, exc.returncode)
        except (OSError, ValueError) as parse_error:
            raise exc from parse_error
    return preflight_from_log(path, 0)


def format_benchmark_preflight(report: dict, log_path: Path | str | None = None) -> str:
    """Human-readable observations and actions, not a new admission decision."""
    def number(value, suffix=''):
        return f'{value:.2f}{suffix}' if type(value) in (int, float) and math.isfinite(value) else 'không đọc được'
    thresholds = report.get('thresholds', {})
    issues = report.get('issues', [])
    lines = [f"Điều kiện máy: {report['status']}",
             'Lý do chặn: ' + (', '.join(issues) if issues else 'không có'),
             'CPU trung vị: ' + number(report.get('cpu_median_pct'), '%')
             + '; giới hạn: ' + number(thresholds.get('benchmark_preflight_max_cpu_pct'), '%'),
             'RAM khả dụng thấp nhất: ' + number(report.get('minimum_available_gib'), ' GiB')
             + '; yêu cầu ít nhất: ' + number(report.get('required_available_gib'), ' GiB')]
    power = report.get('power_diagnostics', [])
    if isinstance(power, list) and power:
        valid = [r for r in power if isinstance(r, dict)]
        ac = sum(r.get('power_plugged') is True for r in valid)
        lines.append(f'Nguồn AC được báo có: {ac}/{len(power)} mẫu (theo bộ đọc trạng thái).')
    hints = {
        'BACKGROUND_CPU_BUSY': 'CPU nền vượt ngưỡng: kết thúc tác vụ nặng không cần thiết, rồi chủ động chạy lại cell này.',
        'INSUFFICIENT_DRIVER_HEADROOM': 'RAM khả dụng chưa đủ: đóng ứng dụng/kernel khác không cần thiết; giữ kernel đang dùng. Không tự hạ heap hoặc ngưỡng để vượt chặn.',
        'HOST_MEMORY_PRESSURE': 'RAM toàn máy đang chịu áp lực; giải phóng tải nền trước khi đo.',
        'ON_BATTERY': 'Hệ điều hành chưa nhận nguồn AC; kiểm tra bộ nguồn và chạy --diagnose-power.',
        'POWER_SOURCE_CHANGED': 'Nguồn điện thay đổi trong lúc kiểm tra; ổn định nguồn rồi kiểm tra lại.',
        'POWER_PROBE_CONFLICT': 'Hai bộ đọc nguồn điện không thống nhất; xem power_diagnosis.json, không tự coi là đang cắm nguồn.',
        'BATTERY_SAVER_ENABLED': 'Bộ đọc báo chế độ tiết kiệm pin đang bật; kiểm tra trạng thái máy trước lượt đo.',
        'POWER_STATE_UNKNOWN': 'Không xác định được nguồn điện; chạy --diagnose-power và đọc thông tin chẩn đoán.',
        'RESOURCE_PROBE_ERROR': 'Lỗi đọc tài nguyên; xem benchmark_preflight_manual.csv và log, không suy ra thiếu RAM.',
        'CPU_STATE_UNKNOWN': 'Không đọc được số đo CPU; xem log/các mẫu tài nguyên.',
        'MEMORY_STATE_UNKNOWN': 'Không đọc được số đo RAM; xem log/các mẫu tài nguyên.',
        'INSUFFICIENT_PREFLIGHT_SAMPLES': 'Chưa có đủ mẫu preflight; xem log, không tự coi mẫu thiếu là đạt.'}
    lines.extend('- ' + hints.get(code, 'Cần kiểm tra mã điều kiện: ' + code) for code in issues)
    if report['admitted']:
        lines.append('Chỉ đạt điều kiện tại thời điểm kiểm tra; benchmark vẫn kiểm tra mới trước khi chạy và từng JVM.')
    else:
        lines.append('Benchmark CHƯA CHẠY. Đây không phải kết quả FAILED của self-test. Không tự chờ hoặc tự thử lại.')
    if log_path is not None:
        lines.append('Log đầy đủ: ' + str(log_path))
    return '\n'.join(lines)


def run_benchmark_attempt(root: Path | str, data_dir: str, profile: str = 'explore', *, benchmark_model: str = 'feature') -> dict:
    """Run once and bind the notebook to a NEW verified benchmark-only attempt.

    A normal resource block may occur after the notebook preflight. It remains
    BLOCKED and cannot reuse a prior attempt or be called successful timing.
    """
    if profile not in ('explore', 'formal'):
        raise ValueError('Invalid profile')
    if benchmark_model not in ('feature','segment'):
        raise ValueError('Invalid benchmark_model')
    root = Path(root).resolve()
    pointer_path = root/'results/benchmark_only_latest.json'
    if pointer_path.is_symlink():
        raise ValueError('Linked benchmark pointer is not allowed')
    previous = json.loads(pointer_path.read_text(encoding='utf-8')).get('run_id') if pointer_path.is_file() else None
    failure = None
    try:
        run_python_checked(root, [str(root/'run_project.py'), '--benchmark-only', '--project', str(root),
                                  '--data-dir', str(data_dir), '--profile', profile, '--benchmark-model', benchmark_model], 'benchmark_only_console.log')
    except PythonCommandError as exc:
        if exc.returncode != 2:
            raise
        failure = exc
    import r11_benchmark
    try:
        verification = r11_benchmark.verify_latest(root/'results')
        expected = 'BENCHMARK_ONLY_BLOCKED' if failure is not None else 'BENCHMARK_ONLY_COMPLETED'
        if (not verification['verified'] or not verification.get('run_id')
                or verification['run_id'] == previous or verification['state'] != expected):
            raise RuntimeError('Không có manifest mới hợp lệ của lệnh vừa chạy; không dùng kết quả cũ.')
        manifest_path = root/'results'/verification['manifest']
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        return {**verification, 'measurement_gate': manifest.get('benchmark_measurement_gate', {})}
    except (OSError, ValueError, KeyError, RuntimeError) as verification_error:
        if failure is not None:
            raise failure from verification_error
        raise



def assert_notebook_runtime(root: Path | str, expected_release: str) -> None:
    """Check both imported modules, not only the notebook's visible heading.

    No reload, fallback to an older release, filesystem write, or guard bypass.
    """
    root = Path(root).resolve()
    import run_project
    observed = {
        'setup_environment.py': (Path(__file__).resolve(), PREFLIGHT_UI_VERSION),
        'run_project.py': (Path(run_project.__file__).resolve(), run_project.PATCH_VERSION),
    }
    issues = [f'{name}: path={path}, version={version!r}'
              for name, (path, version) in observed.items()
              if path != root/name or version != expected_release]
    import r9_runtime
    if (getattr(r9_runtime, 'MAINTENANCE_PATCH', None) != MAINTENANCE_PATCH
            or Path(r9_runtime.__file__).resolve() != root/'r9_runtime.py'):
        issues.append('r9_runtime.py: maintenance patch mismatch; Restart Kernel')
    if issues:
        raise RuntimeError('Bộ mã/kernel không đồng bộ: ' + '; '.join(issues)
                           + '. Chép đủ bộ R19, mở đúng project và Restart Kernel.')


def notebook_project_exit_code(result: dict) -> int:
    """A resource block is neither a software failure nor completed analysis.

    Preserve exit 2 for automation. Only a fully described, internally consistent
    RUN_BLOCKED_BEFORE_RAW may be displayed as a controlled notebook stop.
    """
    state = result.get('state')
    if state in {'INPUT_CHECKED_ONLY', 'COMPLETED_WITH_DATA_QUALIFICATIONS'}:
        return 0
    if state != 'RUN_BLOCKED_BEFORE_RAW':
        raise RuntimeError('Run did not finish successfully; state=' + str(state)
                           + '; inspect run_manifest.json')
    gate = result.get('benchmark_measurement_gate', {})
    admission = result.get('initial_benchmark_preflight', {})
    issues = admission.get('issues')
    if (result.get('raw_scanned') is not False
            or result.get('stages', {}).get('benchmark') != 'BLOCKED_ENVIRONMENT'
            or gate.get('status') != 'BLOCKED_ENVIRONMENT'
            or gate.get('performance_claim_ready') is not False
            or type(gate.get('measurements_retained')) is not int
            or gate['measurements_retained'] != 0
            or gate.get('measurement_plan_complete') is not False
            or admission.get('admitted') is not False
            or admission.get('status') != 'BLOCKED_ENVIRONMENT'
            or not isinstance(issues, list) or not issues
            or any(not isinstance(x, str) or not x.strip() for x in issues)
            or gate.get('reason') != issues):
        raise RuntimeError('Inconsistent blocked-run evidence; do not mark this attempt as a normal resource block.')
    return 2


def run_project_attempt(root: Path | str, runner: str, request: dict) -> dict:
    """Execute once, retain exit semantics, and bind display to this child log.

    Complete/blocked states are checked against the NEW manifest and its hashes.
    Never turn an arbitrary exit 2, stale manifest, failed guard or wrong version
    into a resource block. Never launch Spark again or change memory thresholds.
    """
    import project_analysis as pa
    import local_paths
    from runtime_guard import is_link
    root = Path(root).resolve()
    folder = root/'results'
    mpath = folder/'run_manifest.json'
    log_path = folder/'project_run.log'
    if is_link(folder) or not folder.is_dir() or is_link(mpath) or is_link(log_path):
        raise ValueError('Project output paths must be regular files in results/.')
    if (folder/'.project_run.lock').exists():
        raise RuntimeError('A project run may be active; do not start another notebook.')
    previous = json.loads(mpath.read_text(encoding='utf-8-sig')).get('run_id') if mpath.is_file() else None
    failure = None
    code = 0
    try:
        run_python_checked(root, ['-c', runner, str(root), json.dumps(request, ensure_ascii=False)],
                           'project_run.log')
    except PythonCommandError as exc:
        if exc.returncode != 2:
            raise
        failure = exc
        code = 2
    try:
        text = log_path.read_text(encoding='utf-8-sig')
        if not text.rstrip().endswith(f'Exit code: {code}'):
            raise RuntimeError('The current child log is incomplete.')
        ids = re.findall(r'(?m)^(?:PROJECT|R[0-9]+)_RUN_ID:\s*([^\s]+)\s*$', text)
        if len(ids) != 1:
            raise RuntimeError('No unique run ID in this child log; do not read an old manifest.')
        if is_link(mpath) or not mpath.is_file() or mpath.stat().st_size > 16*1024**2:
            raise ValueError('Missing, linked or oversized current manifest.')
        original_manifest = mpath.read_bytes()
        manifest = json.loads(original_manifest.decode('utf-8-sig'))
        if (not manifest.get('run_id') or manifest['run_id'] != ids[0]
                or manifest['run_id'] == previous
                or manifest.get('patch_version') != PREFLIGHT_UI_VERSION):
            raise RuntimeError('Manifest is stale, belongs to another run, or has the wrong release.')
        if notebook_project_exit_code(manifest) != code:
            raise RuntimeError('Child exit code and manifest state disagree.')
        if (not manifest.get('finished_utc')
                or manifest.get('input_output_guard', {}).get('passed') is not True
                or (folder/'.project_run.lock').exists()):
            raise RuntimeError('Run has not finished safely or input/output guard failed.')
        outputs = manifest.get('outputs')
        if not isinstance(outputs, dict) or not outputs:
            raise RuntimeError('Missing current-run output inventory.')
        for name, item in outputs.items():
            target = pa.outpath(folder, name)
            if (is_link(target) or not target.is_file()
                    or target.stat().st_size != item['bytes']
                    or pa.digest(target) != item['sha256']):
                raise RuntimeError('Current output failed checksum verification: ' + name)
        if any(is_link(p) or not p.is_file() for p in folder.iterdir()):
            raise ValueError('results/ is not flat or contains links.')
        if mpath.read_bytes() != original_manifest:
            raise RuntimeError('Manifest changed while checking; do not seal another run.')
        # run_python_checked has CLOSED this log. Seal only the run ID it printed.
        local_paths.seal_external_log(root, 'project_run.log', manifest['run_id'])
        return {'run_id': manifest['run_id'], 'state': manifest['state'],
                'blocked': code == 2, 'analysis_complete': manifest['state'] == 'COMPLETED_WITH_DATA_QUALIFICATIONS',
                'artifact_integrity_verified': True,
                'initial_preflight': manifest.get('initial_benchmark_preflight', {}),
                'measurement_gate': manifest.get('benchmark_measurement_gate', {})}
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as evidence_error:
        if failure is not None:
            raise failure from evidence_error
        raise


def read_requirements(path):
    lines=[]
    for line in Path(path).read_text(encoding='utf-8-sig').splitlines():
        line=line.split('#',1)[0].strip()
        if line:
            if line.startswith('-') or '://' in line or ';' in line:raise ValueError('Unsupported requirements syntax')
            lines.append(line)
    return lines


def missing_requirements(requirements):
    try:
        from packaging.requirements import Requirement
    except ImportError:
        return list(requirements)
    missing=[]
    for text in requirements:
        req=Requirement(text)
        try: current=metadata.version(req.name)
        except metadata.PackageNotFoundError: missing.append(text);continue
        if current not in req.specifier:missing.append(text)
    return missing


def verify_runtime(root):
    """Checking version metadata alone is insufficient for DLL-backed libraries."""
    probe=r'''
import os,sys,json,importlib,importlib.metadata as md,math,tempfile
os.environ['PROJ_NETWORK']='OFF'
modules=json.loads(sys.argv[1])
report={'python':sys.executable,'python_version':sys.version,'packages':{},'errors':{}}
with tempfile.TemporaryDirectory(prefix='co5135_environment_') as tmp:
    os.environ['MPLCONFIGDIR']=tmp
    for package,module in modules.items():
        try:
            importlib.import_module(module)
            report['packages'][package]=md.version(package)
        except Exception as exc: report['errors'][package]=type(exc).__name__+': '+str(exc)
    if not report['errors']:
        try:
            from pyproj import Transformer, Geod
            from shapely.geometry import Point
            from zoneinfo import ZoneInfo
            xy=Transformer.from_crs('EPSG:4326','EPSG:32648',always_xy=True).transform(106.7,10.77)
            assert all(math.isfinite(v) for v in xy)
            assert Geod(ellps='WGS84').inv(106.7,10.77,106.71,10.77)[2]>0
            assert Point(0,0).buffer(1).area>3
            assert ZoneInfo('Asia/Ho_Chi_Minh') is not None
            report['spatial_probe']='PASS'
        except Exception as exc:report['errors']['spatial_probe']=type(exc).__name__+': '+str(exc)
print(json.dumps(report,ensure_ascii=False))
'''
    process=subprocess.run([sys.executable,'-B','-X','utf8','-c',probe,json.dumps(MODULES)],
        cwd=root,env=child_env(),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding='utf-8',errors='replace',timeout=120)
    if process.returncode:raise RuntimeError('Fresh Python probe failed:\n'+process.stdout+'\n'+process.stderr)
    return json.loads(process.stdout.strip().splitlines()[-1])


def setup(root, install_missing=False):
    root=Path(root).resolve()
    if (root/'results').is_symlink(): raise ValueError('results/ must not be a symlink')
    if not (root/'results').is_dir():raise FileNotFoundError('Giải nén đầy đủ results/.')
    if sys.version_info<(3,10):raise RuntimeError('Cần Python >=3.10; môi trường Windows của project dùng Python 3.11.')
    tempbase=Path(tempfile.gettempdir()).resolve()
    if tempbase==root or root in tempbase.parents:
        raise RuntimeError('TEMP/TMP phải nằm ngoài project để không sinh thư mục build/cache trong project.')
    requirements=read_requirements(root/'requirements.txt')
    missing=missing_requirements(requirements)
    print('Python được kiểm tra/cài thư viện:',sys.executable,flush=True)
    if missing:
        print('Thiếu/không đúng phiên bản:',', '.join(missing),flush=True)
        if not install_missing:raise RuntimeError('Chạy: python -B setup_environment.py --install-missing')
        # A supported wheel is required: do not unexpectedly build pyproj/PROJ from source.
        run_python_checked(root,['-m','pip','install','--no-cache-dir','--only-binary=:all:',
                                 '--disable-pip-version-check','-r',str(root/'requirements.txt')],'dependency_install.log')
    report=verify_runtime(root)
    report['checked_utc']=datetime.now(timezone.utc).isoformat();report['declared_missing_before_install']=missing
    report['installation_requested']=install_missing;report['status']='PASS' if not report['errors'] else 'FAILED'
    p=root/'results/environment_check.json'
    if p.is_symlink(): raise ValueError('Symlink report is forbidden')
    p.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    if report['errors']:
        raise RuntimeError('Có gói đã cài nhưng import/DLL không chạy: '+json.dumps(report['errors'],ensure_ascii=False)+
                           '\nKiểm tra results/environment_check.json. Không bỏ qua spatial_pipeline.')
    print('PASS: các thư viện import được; pyproj/PROJ, Shapely và múi giờ Việt Nam hoạt động.',flush=True)
    return report


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--project',default=str(Path(__file__).resolve().parent))
    p.add_argument('--install-missing',action='store_true')
    a=p.parse_args();setup(a.project,a.install_missing)
