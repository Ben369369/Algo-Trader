"""Build a source-only update with hashes; no account files or credentials."""
import ast
import hashlib
import json
from pathlib import Path
import tarfile

ROOT = Path(__file__).resolve().parent


def main():
    files = [ROOT / name for name in (
        'main.py', 'run_backtest.py', 'verify_deployment.py',
        'SAFETY_CHANGES.md', 'DEPLOY_SAFETY_UPDATE.md', 'OPERATIONS.md', 'requirements.txt')]
    for directory in ('config', 'strategy', 'utils', 'backtest', 'tests'):
        files.extend((ROOT / directory).rglob('*.py'))
    files.append(ROOT / 'data' / 'pipeline.py')
    if (ROOT / 'data' / '__init__.py').exists():
        files.append(ROOT / 'data' / '__init__.py')
    files = sorted(set(files))
    manifest = {}
    for path in files:
        relative = path.relative_to(ROOT).as_posix()
        content = path.read_bytes()
        if path.suffix == '.py':
            ast.parse(content, filename=relative)
        manifest[relative] = hashlib.sha256(content).hexdigest()
    manifest_path = ROOT / 'safety-update-manifest.json'
    manifest_path.write_text(json.dumps(manifest, indent=2) + '\n', encoding='utf-8')
    archive = ROOT / 'tradingbot-safety-update.tar.gz'
    with tarfile.open(archive, 'w:gz') as bundle:
        for path in files + [manifest_path]:
            bundle.add(path, arcname=path.relative_to(ROOT).as_posix(), recursive=False)
    with tarfile.open(archive, 'r:gz') as bundle:
        assert set(bundle.getnames()) == set(manifest) | {manifest_path.name}
        for member in bundle:
            assert member.isfile() and '..' not in Path(member.name).parts
            if member.name in manifest:
                assert hashlib.sha256(bundle.extractfile(member).read()).hexdigest() == manifest[member.name]
    print(f'Validated {len(files)} source/document files; archive: {archive.name}')
    print(f'SHA256: {hashlib.sha256(archive.read_bytes()).hexdigest()}')


if __name__ == '__main__':
    main()
