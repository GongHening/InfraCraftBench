"""F2 container nodes with external devices, fabric, salted oracle and BlobStore."""
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import time

from native_grader.context import InfraError
from native_grader.f2.device import Device
from native_grader.f2.wire import request
from cbtools.runtime.containers import ContainerCluster, sh
from cbtools.runtime.namespace import cpus_spec, parse_cpus
from cbtools.runtime.simaccel import SIM, OraclePool, oracle_module


def deployment_salt(depth):
    """Keep paired simulator outputs stable across sides, retries and deployment order."""
    seed = os.environ.get('ICB_PAIR_SEED')
    case = os.environ.get('ICB_PAIR_CASE')
    if seed is None and case is None:
        return secrets.token_bytes(16)
    if (not re.fullmatch('[0-9a-f]{64}', seed or '') or
            not re.fullmatch(f'F2-D{depth}-[A-Z0-9-]+:[0-9]+', case or '')):
        raise InfraError('invalid or incomplete simulator pairing context')
    # A fresh secret per pair. Neither the seed nor the derived bytes are run evidence.
    return hmac.digest(bytes.fromhex(seed), b'icb/simaccel/v1/' + case.encode('ascii'), 'sha256')[:16]


class InferenceCluster(ContainerCluster):
    def __init__(self, *args, hidden, grader_cpus, **kwargs):
        super().__init__(*args, **kwargs)
        self.hidden, self.params, self.cal = hidden, hidden['params'], hidden['calibration']
        self.depth = hidden['depth']
        self.topology = args[1] if len(args)>1 else kwargs['topology']
        self.devices, self.processes, self.tenants = [], [], {}
        self.salt = deployment_salt(self.depth)
        self.oracle = OraclePool(self.salt)
        self.grader_cpus = parse_cpus(grader_cpus)
        # SIM is <checkout>/infrastructure/simaccel, so the checkout is two levels up.
        self.runtime = Path(os.environ.get('CB_F2_RUNTIME',str(SIM.parents[1] / 'build/f2-runtime'))).resolve()
        self.blob = None
        self.traces = None
        self.weight_root = self.archive.parent.parent/'runtime-data/weights'

    def _spawn(self, args, name, *, salt=False):
        log_path = self.root / 'simaccel' / (name + '.log')
        log_path.parent.mkdir(exist_ok=True)
        with log_path.open('wb') as log:
            if salt:
                read_fd, write_fd = os.pipe()
                try:
                    os.write(write_fd, self.salt)
                    os.close(write_fd)
                    write_fd = -1
                    proc = subprocess.Popen([*args, '--salt-fd', str(read_fd)], pass_fds=(read_fd,),
                                            stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                finally:
                    os.close(read_fd)
                    if write_fd != -1:
                        os.close(write_fd)
            else:
                proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        self.processes.append(proc)
        return proc

    def before_start(self):
        (self.root/'simaccel').mkdir(mode=0o700)
        device_count = len(self.topology['devices'])
        if len(self.grader_cpus) < device_count + 2:
            raise InfraError(f'F2 needs at least {device_count+2} grader CPUs (devices, fabric and verifier)')
        oracle_module()
        from simaccel_oracle.canary import canary, to_json
        (self.root/'simaccel/canary.json').write_text(to_json(canary(self.salt)))
        if self.depth >= 6:
            from cbtools.runtime.telemetry import TraceCollector
            self.traces = TraceCollector(('10.77.0.1',0),self.root/'simaccel/traces.jsonl')
            self.traces.start()
            fabric = self.root/'simaccel/fabric.sock'
            self._spawn([str(SIM/'daemon/bin/simfabric'), '--socket', str(fabric),
                         '--cpuset', str(self.grader_cpus[-2])], 'fabric', salt=True)
        for t in self.cal.get('tenants', []):
            self.tenants[t['id']] = {k:v for k,v in t.items() if k not in ('dev_key','note')}
            self.tenants[t['id']]['api_key'] = 'sk-' + secrets.token_hex(16)
            if self.depth >= 6:
                self.tenants[t['id']]['batch_weight'] = self.cal['batch_weights'][t['id']]
        if self.depth >= 5:
            from cbtools.runtime.blobstore import BlobStore, create_weights
            create_weights(self.weight_root, self.params, self.depth)
            self.blob = BlobStore(self.weight_root, ('10.77.0.1', 0), 'bst-'+secrets.token_hex(16),
                                  self.root/'simaccel/blobstore.jsonl')
            self.blob.start()

    def prepare_data(self, node):
        # An ordinary ext4 loop volume enforces the visible per-node capacity. No disk faults are injected in F2.
        backing=node.root/'data.ext4'
        with backing.open('wb') as stream:
            stream.truncate(node.volume_bytes)
        sh('mkfs.ext4','-q','-F','-m','0','-E','nodiscard,lazy_itable_init=0,lazy_journal_init=0',str(backing),timeout=600)
        sh('mount','-o','loop,noatime',str(backing),str(node.data_dir))
        os.chown(node.data_dir,1000,1000)

    def node_flags(self, node):
        return ['--otlp',self.traces.url] if self.traces else []

    def node_mounts(self, node):
        mounts = ['-v', f'{self.runtime}/shared:/opt/infracraftbench:ro',
                  '-e', 'LD_LIBRARY_PATH=/opt/infracraftbench/lib',
                  '-e', 'PYTHONPATH=/opt/infracraftbench/python',
                  '-e', 'SIMTOK_LIB=/opt/infracraftbench/lib/libsimtok.so',
                  '-e', 'SIMTOK_VOCAB=/opt/infracraftbench/share/simtok-v0.merges']
        if self.depth < 5:
            mounts += ['-v', f'{self.runtime}/models:/models:ro']
        for spec in (d for d in self.topology['devices'] if d['node'] == node.name):
            public_dir = self.root/'simaccel'/f'{node.name}-public'
            public_dir.mkdir(mode=0o755, exist_ok=True)
            public = public_dir/f"simaccel-{spec['index']}.sock"
            admin = self.root/'simaccel'/f'{node.name}-admin.sock'
            logs = self.root/'simaccel'/f'{node.name}-events'
            args = [str(SIM/'daemon/bin/simaccel-daemon'), '--socket', str(public), '--admin-socket', str(admin),
                    '--device-index', str(spec['index']), '--hbm-bytes', str(int(spec['hbm_gib']) << 30),
                    '--block-tokens', str(self.params['device']['block_tokens']),
                    '--vocab', str(SIM/'simtok/vocab/simtok-v0.merges'), '--event-dir', str(logs),
                    '--canary-expect-file', str(self.root/'simaccel/canary.json'),
                    '--cpuset', str(self.grader_cpus[len(self.devices)]),
                    '--lora-slots', str(spec.get('lora_slots', 0))]
            if self.depth < 5:
                args += ['--models-root', str(self.runtime/'models')]
            else:
                args += ['--node-data', f'/data={node.data_dir}', '--weights-manifest', str(self.weight_root/'manifests.jsonl'),
                         '--verify-cpuset', str(self.grader_cpus[-1])]
            if self.depth >= 6:
                args += ['--fabric-socket', str(self.root/'simaccel/fabric.sock'), '--device-uid', node.name]
            proc = self._spawn(args, node.name, salt=True)
            deadline = time.monotonic() + 120
            while not public.exists() or not admin.exists():
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise InfraError(f'SimAccel {node.name} failed to start; see simulator log')
                time.sleep(0.1)
            os.chmod(public, 0o666)
            device = Device(node.name, spec['index'], public, admin, logs)
            proof = device.rpc('GetAdminInfo')['startup_proof']
            if not all(proof.get(k) for k in ('passed','expectation_matched','differs_from_dev','paths_agree')):
                raise InfraError('SimAccel startup salt proof failed')
            self.devices.append(device)
            mounts += ['-v', f'{public_dir}:/run/idd:ro']
        return mounts

    def deployer_mounts(self):
        return ['-v', f'{self.runtime}/shared:/opt/infracraftbench:ro', '-e', 'PYTHONPATH=/opt/infracraftbench/python']

    def inventory(self, task, variant, config):
        inv = super().inventory(task, variant, config)
        for node in inv['nodes']:
            specs = [d for d in self.topology['devices'] if d['node'] == node['name']]
            if specs:
                node['devices'] = [{'index': d['index'], 'socket': d['socket'], 'hbm_bytes': int(d['hbm_gib']) << 30} for d in specs]
        inv['models'] = self.topology.get('models', [])
        inv['config'].update({'tenants': list(self.tenants.values())} if self.depth >= 4 else {})
        if self.blob:
            inv['blobstore'] = {'url': self.blob.url, 'token': self.blob.token}
        return inv

    def node_down(self, name, **kwargs):
        if self.depth >= 6 and name == 'n6':
            raise InfraError('F2-D6 contract does not permit taking n6 down')
        event = super().node_down(name, **kwargs)
        for device in self.devices:
            if device.node == name:
                device.rpc('Wipe')
                if self.depth >= 6:
                    device.rpc('LinkFault', {'kind': 'LINK_FAULT_DOWN'})
        return event

    def node_up(self, name, **kwargs):
        for device in self.devices:
            if device.node == name and self.depth >= 6:
                device.rpc('ClearLinkFault')
        return super().node_up(name, **kwargs)

    def after_stop(self):
        if self.traces:
            self.traces.stop()
        if self.blob:
            self.blob.stop()
        for process in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        self.oracle.close()
        if (self.root/'simaccel').exists():
            shutil.copytree(self.root/'simaccel', self.archive/'simaccel', dirs_exist_ok=True,
                            ignore=shutil.ignore_patterns('*.sock', '*-public'))

    def set_serving(self, ctx, mode):
        body = {'mode': mode}
        if mode == 'disaggregated':
            body.update(prefill_devices=1, decode_devices=2)
        ctx.admin('/serving-config', body, method='PUT', schema='ServingConfig')
        deadline = time.monotonic() + float(ctx.cal.get('serving_apply_ms', 30000))/1000
        while True:
            views = [ctx.admin('/serving-config',i=i,schema='ServingConfig') for i in range(len(ctx.endpoints['services']['admin']))]
            if all(v['state']=='applied' and v['mode']==mode for v in views):
                if mode=='disaggregated':
                    ctx.check(all(v.get('prefill_devices')==1 and v.get('decode_devices')==2 for v in views),
                              'applied serving config reports different pool sizes')
                ctx.sleep(ctx.cal['proc_recover_ms']/1000)
                return views[0]
            ctx.check(time.monotonic() < deadline, 'serving config failed to apply by deadline')
            time.sleep(1)

    def rollout(self, ctx, *, model='sim-7b', version='v2', percent=20, auto_rollback=False):
        response = request(ctx.addr('admin'),ctx.params['admin']['prefix']+'/rollouts',
                           {'model':model,'to_version':version,'percent':percent,'auto_rollback':auto_rollback},timeout=5)
        ctx.check(response.status==200, f'rollout returned {response.status}')
        ctx.validate(response.json(),'Rollout','rollout')
        return response.json()
