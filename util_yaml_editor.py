"""Read and save the original text of one selected FP_AV YAML file."""

import codecs
import hashlib
import logging
import os
from pathlib import Path
import re
import stat
import tempfile
import threading

import yaml

from .util_jobs import resolve_yaml_files


logger = logging.getLogger(__name__)


class AvYamlEditor:
    _lock = threading.Lock()

    @staticmethod
    def _revision(raw, metadata):
        identity = f'{metadata.st_dev}:{metadata.st_ino}:{metadata.st_mtime_ns}:{metadata.st_mode}'.encode()
        return hashlib.sha256(identity + b'\0' + raw).hexdigest()

    @classmethod
    def _snapshot(cls, filename):
        # Resolve an allowed alias so saving replaces its target and preserves the link.
        path = Path(resolve_yaml_files([filename])[0]).resolve()
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), 'rb') as source:
            raw = source.read()
            metadata = os.fstat(source.fileno())
        return path, raw, metadata, cls._revision(raw, metadata)

    @classmethod
    def read(cls, filename):
        try:
            _, raw, _, revision = cls._snapshot(filename)
            content = raw.decode('utf-8-sig')
            return {'ret': 'success', 'content': content, 'revision': revision,
                    'newline': 'windows' if '\r\n' in content else 'unix'}
        except (OSError, UnicodeError):
            return {'ret': 'fail', 'msg': 'YAML 파일을 읽지 못했습니다. UTF-8 인코딩과 파일 접근 권한을 확인해주세요.'}
        except ValueError as exc:
            return {'ret': 'fail', 'msg': str(exc)}

    @classmethod
    def save(cls, filename, content, revision):
        try:
            parsed = yaml.safe_load(content)
        except yaml.YAMLError as exc:
            mark = getattr(exc, 'problem_mark', None)
            location = f' ({mark.line + 1}행 {mark.column + 1}열)' if mark is not None else ''
            return {'ret': 'fail', 'msg': 'YAML 문법 오류' + location + '를 수정해주세요.'}
        if not isinstance(parsed, dict):
            return {'ret': 'fail', 'msg': 'YAML 최상위 값은 키와 값으로 이루어진 매핑이어야 합니다.'}

        temporary = None
        try:
            with cls._lock:
                path, original, metadata, current = cls._snapshot(filename)
                if not revision or revision != current:
                    return {'ret': 'conflict', 'msg': '다른 화면이나 작업에서 YAML을 변경했습니다. 편집 내용을 복사해 둔 뒤 다시 불러와주세요.'}
                old_text = original.decode('utf-8-sig')
                normalized = content.replace('\r\n', '\n').replace('\r', '\n')
                if normalized == old_text.replace('\r\n', '\n').replace('\r', '\n'):
                    raw = original
                else:
                    ending = re.search(r'\r\n|\r|\n', old_text)
                    text = normalized.replace('\n', ending.group() if ending else '\n')
                    raw = (codecs.BOM_UTF8 if original.startswith(codecs.BOM_UTF8) else b'') + text.encode('utf-8')
                descriptor, temporary = tempfile.mkstemp(prefix='.fp_av_yaml.', suffix='.tmp', dir=path.parent)
                with os.fdopen(descriptor, 'wb') as target:
                    target.write(raw)
                    own = os.fstat(target.fileno())
                    if (own.st_uid, own.st_gid) != (metadata.st_uid, metadata.st_gid):
                        os.fchown(target.fileno(), metadata.st_uid, metadata.st_gid)
                    os.fchmod(target.fileno(), stat.S_IMODE(metadata.st_mode))
                    target.flush()
                    os.fsync(target.fileno())
                    saved_metadata = os.fstat(target.fileno())
                # Check for external changes again immediately before replacing the file.
                latest_path, _, _, latest = cls._snapshot(filename)
                if latest_path != path or latest != revision:
                    return {'ret': 'conflict', 'msg': '저장 중 YAML이 변경되어 덮어쓰지 않았습니다. 편집 내용을 보존하고 다시 불러와주세요.'}
                os.replace(temporary, path)
                temporary = None
                return {'ret': 'success', 'revision': cls._revision(raw, saved_metadata), 'msg': 'YAML을 저장했습니다.'}
        except (OSError, UnicodeError) as exc:
            logger.warning('YAML 원문 저장 실패 (%s)', type(exc).__name__)
            return {'ret': 'fail', 'msg': 'YAML을 저장하지 못했습니다. 기존 파일과 편집 내용은 유지됩니다. 접근 권한과 저장 공간을 확인해주세요.'}
        except ValueError as exc:
            return {'ret': 'fail', 'msg': str(exc)}
        finally:
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except OSError:
                    logger.warning('YAML 편집 임시 파일을 정리하지 못했습니다.')
