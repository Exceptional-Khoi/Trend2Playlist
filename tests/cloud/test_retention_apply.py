"""GKE retention apply is scoped to a new alias in the owned namespace."""
import json

from .cases import case


@case('D1-RET-001', 'Retention removes expired QA generation and preserves active and rollback', 60,
      kind='reliability', destructive=True, timeout=630)
def test_retention_apply(stack):
    job = stack.batch('qa_retention.py', timeout=500)
    logs = stack.kube('logs', '-n', stack.namespace, 'job/'+job, '--tail=160')
    prefix = 'QA RETENTION RESULT '
    proof, = [json.loads(line[len(prefix):]) for line in logs.splitlines() if line.startswith(prefix)]
    assert proof['namespace'] == stack.namespace
    assert proof['pinned_protected'] and proof['repeated_cleanup_unchanged']
    stack.save('retention-apply.json', proof)
    stack.trace('retention_ownership_and_removal', 'PASS', proof)
