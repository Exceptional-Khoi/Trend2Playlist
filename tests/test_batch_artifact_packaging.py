import hashlib
import json
from pathlib import Path
import runpy

import pytest

PACKAGE = runpy.run_path(str(Path(__file__).resolve().parents[1]/'scripts/package-batch-insights.py'))


def test_batch_configmap_has_deterministic_hash_and_required_files():
    cm, cron = PACKAGE['build'](PACKAGE['ROOT'],'music-e2e-package')
    files = json.loads(cm['data']['batch-checksums.json'])
    assert all(digest == hashlib.sha256(cm['data'][name].encode()).hexdigest() for name,digest in files.items())
    digest = hashlib.sha256(json.dumps(files,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    assert cm['metadata']['name'] == 'batch-code-'+digest[:16]
    assert cm['immutable'] and cron['spec']['suspend']
    assert {'batch_insights.py','batch_insight_views.py','batch_retention.py','insights.py','submit.sh'} <= set(files)
    pod = cron['spec']['jobTemplate']['spec']['template']['spec']
    assert pod['volumes'][0]['configMap']['name']==cm['metadata']['name']
    assert {'name':'BATCH_ARTIFACT_SHA256','value':digest} in pod['containers'][0]['env']


def test_batch_artifact_fails_closed_if_retention_is_missing(tmp_path):
    for name in PACKAGE['FILES']:
        if name.endswith('batch_retention.py'):
            continue
        file = tmp_path/name
        file.parent.mkdir(parents=True,exist_ok=True)
        file.write_text('# fixture\n',encoding='utf8')
    with pytest.raises(FileNotFoundError,match='batch_retention'):
        PACKAGE['build'](tmp_path,'music-e2e-package')
