"""Installed-code provenance; no raw access, directory creation or result promotion."""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import hashlib
import importlib.metadata
import platform
from pathlib import Path

VERSION = 'R19.0-FrozenFormalProtocol'
MODULES = ('run_project.py', 'r9_runtime.py', 'r17_watchdog.py', 'r18_deadline.py',
           'r17_suite.py', 'r18_protocol.py', 'r19_formal.py', 'r19_acceptance.py',
           'r19_report.py', 'r19_release.py', 'GraphXJob.scala')
PACKAGES = ('numpy', 'pandas', 'scipy', 'shapely', 'pyproj', 'psutil', 'matplotlib', 'tzdata')


def file_hash(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def execution_identity(root):
    root = Path(root)
    return {'release': VERSION,
            'runtime_files_sha256': {n: file_hash(root/n) for n in MODULES if (root/n).is_file()},
            'missing_runtime_files': [n for n in MODULES if not (root/n).is_file()],
            'package_manifest_sha256': file_hash(root/'PACKAGE_FILES.json') if (root/'PACKAGE_FILES.json').is_file() else None,
            'watchdog_patch': 'R18.0.1-IndependentDeadlineGuard',
            'exporter_version_is_not_execution_version': True}


def runtime_identity():
    versions = {}
    for name in PACKAGES:
        try:
            versions[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            versions[name] = None
    return {'python': platform.python_version(), 'implementation': platform.python_implementation(),
            'executable': str(Path(sys.executable).resolve()), 'system': platform.system(),
            'machine': platform.machine(), 'packages': versions}


def require_release(root):
    from verify_package import verify
    root = Path(root).resolve()
    result = verify(root)
    if not result['verified']:
        raise RuntimeError('Installed R19 release is incomplete/mixed: ' + '; '.join(result['issues']))
    import run_project, setup_environment, r9_runtime, r18_deadline
    for module, name in ((run_project, 'run_project.py'), (setup_environment, 'setup_environment.py'),
                         (r9_runtime, 'r9_runtime.py'), (r18_deadline, 'r18_deadline.py')):
        if Path(module.__file__).resolve() != root/name:
            raise RuntimeError('Wrong module path; restart the selected kernel: ' + name)
    if (run_project.PATCH_VERSION != VERSION or setup_environment.PREFLIGHT_UI_VERSION != VERSION
            or r9_runtime.MAINTENANCE_PATCH != r18_deadline.MAINTENANCE_PATCH):
        raise RuntimeError('Loaded R19 modules are stale; Restart Kernel. Do not bypass the guard.')
    return result
