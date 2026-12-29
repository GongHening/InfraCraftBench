"""Install the X3 participant admission boundary in an evaluator-owned kind cluster."""
from __future__ import annotations

import json

from deploy_health import AUDIT_DENIAL


NAMESPACE_LABEL = 'infracraftbench.io/x3-participant'


def install(k, inventory):
    api = 'admissionregistration.k8s.io/v1'
    name = 'x3-participant-mounts'
    paths = json.dumps(sorted(inventory['mounts'].values()))
    validates = [
        ('!has(object.spec.hostPID) || !object.spec.hostPID', 'Host PID namespaces are unavailable.'),
        ('!has(object.spec.hostIPC) || !object.spec.hostIPC', 'Host IPC namespaces are unavailable.'),
        ('!has(object.spec.hostNetwork) || !object.spec.hostNetwork', 'Host network namespaces are unavailable.'),
        ('!has(object.spec.volumes) || object.spec.volumes.all(v, !has(v.hostPath) || v.hostPath.path in ' + paths + ')',
         'Use the evaluator-provided hostPath mounts.'),
    ]
    for field in ('containers', 'initContainers', 'ephemeralContainers'):
        containers = 'object.spec.' + field
        prefix = '!has(%s) || %s.all(c, ' % (containers, containers)
        validates.append((prefix + '!has(c.securityContext) || '
                          '((!has(c.securityContext.privileged) || !c.securityContext.privileged) && '
                          '(!has(c.securityContext.capabilities) || !has(c.securityContext.capabilities.add) || '
                          'size(c.securityContext.capabilities.add) == 0)))',
                          'Participant containers cannot request privileges or added capabilities.'))
        # The public skeleton omits readOnly on the socket directory. Keep
        # isolation enforced but identify that admission conflict separately.
        audit = json.dumps(inventory['mounts']['audit_dir'])
        for op, message in [('==', AUDIT_DENIAL),
                            ('!=', 'Evaluator host paths must remain read-only with private mount propagation.')]:
            validates.append((prefix + '!has(c.volumeMounts) || c.volumeMounts.all(m, '
                              '!has(object.spec.volumes) || !object.spec.volumes.exists(v, v.name == m.name && '
                              f'has(v.hostPath) && v.hostPath.path {op} {audit}) || '
                              '(has(m.readOnly) && m.readOnly && (!has(m.mountPropagation) || m.mountPropagation == "None"))))',
                              message))
    policy = {
        'apiVersion': api, 'kind': 'ValidatingAdmissionPolicy', 'metadata': {'name': name},
        'spec': {
            'failurePolicy': 'Fail',
            'matchConstraints': {
                'resourceRules': [{'apiGroups': [''], 'apiVersions': ['v1'], 'operations': ['CREATE', 'UPDATE'],
                                   'resources': ['pods', 'pods/ephemeralcontainers']}],
            },
            'validations': [{'expression': expression, 'message': message} for expression, message in validates],
        },
    }
    binding = {
        'apiVersion': api, 'kind': 'ValidatingAdmissionPolicyBinding', 'metadata': {'name': name},
        'spec': {
            'policyName': name, 'validationActions': ['Deny'],
            'matchResources': {'namespaceSelector': {'matchLabels': {NAMESPACE_LABEL: 'true'}}},
        },
    }
    k('apply', '-f', '-', input=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': [policy, binding]}))
    k('label', 'namespace', 'rlpost-sut', NAMESPACE_LABEL + '=true')
