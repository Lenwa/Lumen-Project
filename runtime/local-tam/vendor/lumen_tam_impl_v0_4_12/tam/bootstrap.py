from __future__ import annotations
import hashlib, json
from pathlib import Path

class BootstrapConfigError(ValueError):
    pass

ROOT = Path(__file__).resolve().parents[1]
SEALED_BOOTSTRAP_PATH = ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.12.json'
SEALED_BOOTSTRAP_SHA256 = 'bf4c9b1606d5e36e9cfd90aa56a4d0032596064eeb77364c912496987b5e82fa'

_PINNED_BOOTSTRAPS = {
    '0.4.5': (ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.5.json', '962ff20edb460a8aed4e6fa5f738bf2e0a2068a2f6fb0f3e128ab93f90706f18'),
    '0.4.6': (ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.6.json', 'a1eade5b715c7f740d0f9a65760f3e85e592b04be4078b2d00122f3ea2d41674'),
    '0.4.7': (ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.7.json', 'ca3852d981393a2704d632842648f76cf664be2410e0f023f9151128d8ffd267'),
    '0.4.8': (ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.8.json', 'fd2788a9e77d1583141dc76c9c5996fa39f4cea9355733d08f22a77ddf0f9306'),
    '0.4.9': (ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.9.json', 'a0a17ccc8602455849897f305804ff360f3c77fe18ef7df6851360a93b481e7f'),
    '0.4.10': (ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.10.json', '50b7fa86ac8638077ead321f9a93f69b6563e42d0cb86e58d3476f62c1a57615'),
    '0.4.11': (ROOT / 'policy' / 'trusted_runtime_bootstrap.v0.4.11.json', 'd02fe8c398b1bb66f68654d630196f1d57a342c58148b00a63785496470bf260'),
    '0.4.12': (SEALED_BOOTSTRAP_PATH, SEALED_BOOTSTRAP_SHA256),
}

_BASE_REQUIRED_KEYS = {
    'config_version','trusted_issuers','trusted_finality_issuers','trusted_migration_issuers',
    'trusted_capability_issuers','allowed_provenance_root_issuers','provenance_root_public_keys','provisioning_authority'
}

def _validate_cfg(cfg, version):
    required=set(_BASE_REQUIRED_KEYS)
    if version in {'0.4.6','0.4.7','0.4.8','0.4.9','0.4.10','0.4.11','0.4.12'}:
        required.add('allowed_live_route_classes')
    if version in {'0.4.8','0.4.9','0.4.10','0.4.11','0.4.12'}:
        required.add('trusted_forensic_issuers')
    if set(cfg) != required or cfg.get('config_version') != version:
        raise BootstrapConfigError('sealed bootstrap configuration shape/version mismatch')
    if 'TEST_CAPABILITY_AUTHORITY' in set(cfg['trusted_capability_issuers']):
        raise BootstrapConfigError('test capability authority forbidden in sealed non-test bootstrap')
    root_issuers=set(cfg['allowed_provenance_root_issuers'])
    if set(cfg['provenance_root_public_keys']) != root_issuers:
        raise BootstrapConfigError('sealed provenance root issuer/key set mismatch')
    for key_hex in cfg['provenance_root_public_keys'].values():
        if not isinstance(key_hex,str) or len(bytes.fromhex(key_hex)) != 32:
            raise BootstrapConfigError('sealed provenance public key malformed')
    pa=cfg['provisioning_authority']
    if set(pa) != {'issuer_ref','public_key_hex'} or len(bytes.fromhex(pa['public_key_hex'])) != 32:
        raise BootstrapConfigError('sealed provisioning authority malformed')
    if version in {'0.4.6','0.4.7','0.4.8','0.4.9','0.4.10','0.4.11','0.4.12'} and not isinstance(cfg.get('allowed_live_route_classes'), list):
        raise BootstrapConfigError('sealed live-route class list malformed')
    if version in {'0.4.8','0.4.9','0.4.10','0.4.11','0.4.12'}:
        forensic=set(cfg.get('trusted_forensic_issuers') or ())
        if not forensic or any(not isinstance(x,str) or not x for x in forensic):
            raise BootstrapConfigError('sealed forensic issuer set malformed')
    return cfg

def load_bootstrap_config_version(version:str):
    try:
        path,pinned=_PINNED_BOOTSTRAPS[version]
    except KeyError as e:
        raise BootstrapConfigError('unsupported sealed bootstrap version') from e
    raw=path.read_bytes(); digest=hashlib.sha256(raw).hexdigest()
    if digest != pinned:
        raise BootstrapConfigError('sealed bootstrap configuration digest mismatch')
    cfg=json.loads(raw)
    return _validate_cfg(cfg,version), 'sha256:'+digest

def load_sealed_bootstrap_config():
    return load_bootstrap_config_version('0.4.12')
