"""R12 bounded cleanup of ONLY this process's freshly allocated OS TEMP directory.
A cleanup warning cannot hide the original compute error. Never sweeps OS TEMP.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import os, re, shutil, stat, tempfile, time
from pathlib import Path


class Workspace:
    def __init__(self, project_root, label, recorder=None, *, delays=(0.0,0.1,0.3,0.6),
                 remover=shutil.rmtree, sleeper=time.sleep):
        if not re.fullmatch(r'[A-Za-z0-9_]+', label):
            raise ValueError('Invalid temporary workspace label')
        self.root = Path(project_root).resolve()
        self.base = Path(tempfile.gettempdir()).resolve()
        if self.base == self.root or self.root in self.base.parents:
            raise ValueError('OS TEMP must be outside the project')
        if not delays or any(type(d) not in (int,float) or not 0 <= d <= 5 for d in delays):
            raise ValueError('Invalid bounded cleanup delays')
        self.delays, self.remover, self.sleeper = tuple(delays), remover, sleeper
        self.recorder, self.label, self.path = recorder, label, None

    def __enter__(self):
        self.path = Path(tempfile.mkdtemp(prefix='co5135_r12_'+self.label+'_', dir=self.base))
        self.name = str(self.path)
        self.identity = (self.path.stat().st_dev, self.path.stat().st_ino)
        return self.name

    def _readonly(self, func, filename, exc_info):
        # shutil.rmtree does not follow directory symlinks. Do not chmod a link.
        p = Path(filename)
        if not (p == self.path or self.path in p.parents) or p.is_symlink():
            raise exc_info[1]
        if not isinstance(exc_info[1], PermissionError):
            raise exc_info[1]
        os.chmod(p, stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR)
        func(filename)

    def __exit__(self, exc_type, exc, tb):
        report = {'label':self.label, 'path':self.name, 'attempts':0,
                  'status':'NOT_CHECKED', 'compute_exception_present':exc_type is not None,
                  'deletion_scope':'only_the_freshly_allocated_workspace'}
        for delay in self.delays:
            if not self.path.exists() and not self.path.is_symlink():
                report['status']='CLEANED'; break
            try:
                if self.path.is_symlink() or self.path.resolve().parent != self.base:
                    raise ValueError('Workspace root replaced by link or moved')
                identity = (self.path.stat().st_dev, self.path.stat().st_ino)
                if identity != self.identity:
                    raise ValueError('Workspace identity changed; refusing cleanup')
                if delay: self.sleeper(delay)
                report['attempts'] += 1
                self.remover(self.path, onerror=self._readonly)
                report['status']='CLEANED'
                break
            except ValueError as error:
                report.update(status='REFUSED_UNSAFE_PATH',error=str(error)); break
            except OSError as error:
                report.update(status='RESIDUAL_TEMP',error=type(error).__name__+': '+str(error))
        if self.recorder is not None: self.recorder(report)
        if report['status'] != 'CLEANED':
            print('R12 TEMP warning:',report['status'],report['path'],flush=True)
        return False
