#!/usr/bin/env python3
"""Render an immutable, checksum-verified Batch artifact without contacting Kubernetes."""
import argparse
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import re

import yaml

ROOT = Path(__file__).resolve().parents[1]
FILES = ('spark/submit.sh', 'spark/batch_insights.py', 'spark/batch_retention.py',
         'spark/jobs_common.py', 'shared/batch_insight_views.py', 'serving/insights.py',
         'shared/provinces.py', 'shared/textnorm.py')
LABEL = re.compile(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?')


def build(root, namespace):
    if not LABEL.fullmatch(namespace):
        raise ValueError('Invalid Kubernetes namespace')
    data = {}
    for path in FILES:
        source = root / path
        code = source.read_text(encoding='utf8')
        if not code.strip():
            raise ValueError(f'Empty dependency: {path}')
        if source.suffix == '.py':
            compile(code, path, 'exec')
        data[source.name] = code
    files = {name:sha256(code.encode()).hexdigest() for name,code in data.items()}
    fingerprint = sha256(json.dumps(files,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    data['batch-checksums.json'] = json.dumps(files,sort_keys=True)
    config = {'apiVersion':'v1','kind':'ConfigMap','immutable':True,
              'metadata':{'name':'batch-code-'+fingerprint[:16],'namespace':namespace,
                          'annotations':{'trend2playlist.io/code-sha256':fingerprint}},'data':data}
    cron = yaml.safe_load((root/'k8s/43-batch-insights.yaml').read_text(encoding='utf8'))
    cron['metadata']['namespace'] = namespace
    cron['spec']['suspend'] = True
    template = cron['spec']['jobTemplate']['spec']['template']
    template['metadata'].setdefault('annotations',{})['trend2playlist.io/code-sha256'] = fingerprint
    template['spec']['volumes'][0]['configMap']['name'] = config['metadata']['name']
    template['spec']['containers'][0]['env'].append({'name':'BATCH_ARTIFACT_SHA256','value':fingerprint})
    return config,cron


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--namespace',required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--stage-job',help='Render a standalone staging Job as well as the suspended CronJob')
    args=parser.parse_args()
    config,cron=build(ROOT,args.namespace)
    manifests=[config,cron]
    if args.stage_job:
        if not LABEL.fullmatch(args.stage_job):
            parser.error('Invalid Job name')
        spec=deepcopy(cron['spec']['jobTemplate']['spec'])
        spec['template']['spec']['containers'][0]['args']=[
            'exec bash /opt/app/submit.sh batch_insights.py batch-insights 1 --stage --retention dry-run'
        ]
        manifests.append({'apiVersion':'batch/v1','kind':'Job',
                          'metadata':{'name':args.stage_job,'namespace':args.namespace},'spec':spec})
    args.output.write_text(json.dumps({'apiVersion':'v1','kind':'List','items':manifests},indent=2),encoding='utf8')


if __name__=='__main__':
    main()
