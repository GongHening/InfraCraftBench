"""Disposable S2 nodes, private SimAccel daemons and authenticated F2 node agents."""
import hmac
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import time
import urllib.error
import urllib.request

from cbtools.common.serialization import load_yaml
from cbtools.paths import repository_root
from cbtools.runtime.blobstore import BlobStore, create_weights
from cbtools.runtime.simaccel import Device, OraclePool, SIM, oracle_module


DEFAULT_NODE_IMAGE = 'infracraftbench-node:dev'
DEFAULT_SDK_IMAGE = 'infracraftbench-sdk:local'
ENDPOINTS = ('llm', 'admin', 'metrics', 'billing')


class DeploymentFailed(RuntimeError):
    """deploy.sh up did not bring up a usable deployment."""


def shell(*args, check=True, timeout=300):
    p = subprocess.run([str(x) for x in args], stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f'{args[0]} {args[1]} exited {p.returncode}: {p.stderr.decode(errors="replace")[-800:]}')
    return p


def write(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2) + '\n')


def url(method, address, payload=None, token=None, timeout=10):
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(address, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        raw = response.read()
        return json.loads(raw) if response.headers.get_content_type() == 'application/json' else raw


def read_endpoints(path):
    try:
        if path.is_symlink():
            raise ValueError('a symbolic link')
        endpoints = json.loads(path.read_bytes())
        # The evidence is strict JSON in UTF-8.
        json.dumps(endpoints, ensure_ascii=False, allow_nan=False).encode()
        services = endpoints['services']
        for name in ENDPOINTS:
            addresses = services[name]
            if not isinstance(addresses, list) or not addresses or not all(
                    isinstance(a, str) and re.fullmatch(r'[A-Za-z0-9.-]+:[0-9]{1,5}', a) for a in addresses):
                raise ValueError(f'{name} is not a list of host:port')
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise DeploymentFailed(f'unusable endpoints file: {type(error).__name__}: {error}') from error
    return endpoints


def accepts(address):
    host, port = address.rsplit(':', 1)
    try:
        socket.create_connection((host, int(port)), timeout=5).close()
    except (OSError, OverflowError):
        return False
    return True


class Facility:
    def __init__(self, base, app, scratch, runtime, sut_cpus, facility_cpus, *, pilot=False, native_daemon=None, trial_key=None):
        if not pilot and (len(set(sut_cpus)) < 12 or len(set(facility_cpus)) < 7 or set(sut_cpus) & set(facility_cpus)):
            raise ValueError('full trials need twelve separate participant and seven evaluator CPUs')
        if len(set(sut_cpus)) < 2 or not facility_cpus:
            raise ValueError('need two participant CPUs and a private daemon CPU')
        self.base, self.app, self.scratch, self.runtime = map(Path, (base, app, scratch, runtime))
        self.sut_cpus, self.facility_cpus = sut_cpus, facility_cpus
        self.node_image = os.environ.get('S2_NODE_IMAGE', DEFAULT_NODE_IMAGE)
        self.sdk_image = os.environ.get('S2_SDK_IMAGE', DEFAULT_SDK_IMAGE)
        # Align oracle output lengths and early stops, never deployment credentials.
        self.trial_key = trial_key
        self.salt = hmac.digest(trial_key, b'oracle', 'sha256')[:16] if trial_key is not None else secrets.token_bytes(16)
        self.name = 'cb-s2-' + secrets.token_hex(4)
        self.deployment_token = secrets.token_hex(24)
        self.oracle = OraclePool(self.salt)
        self.processes, self.containers, self.devices = [], [], {}
        self.nodes, self.private_tokens = [], {}
        self.blob = None
        self.owns_network = False
        self.pilot = pilot
        self.native_daemon = Path(native_daemon).resolve(strict=True) if native_daemon else None
        self.audit_files = {}
        self.agent_binary = self.runtime / 'idnode'
        self.data = self.scratch / 'nodes'
        self.gateway = None
        self.info = {}
        self.adapter_failures = []

    def verify_participant_images(self, out):
        receipt = {}
        cpus = str(self.facility_cpus[-1])
        for role, configured in (('node', self.node_image), ('sdk', self.sdk_image)):
            image = shell('docker', 'image', 'inspect', '--format', '{{.Id}}', configured).stdout.decode().strip()
            execution = ('docker', 'run', '--rm', '--network', 'none', '--cpuset-cpus', cpus,
                         '--user', '1000:1000', '--entrypoint')
            probe = """import json, subprocess, sys
command = 'import sys; print(sys.version.split()[0])'
print(json.dumps({'executable': sys.executable, 'python': sys.version.split()[0],
                  'child_python': subprocess.check_output([sys.executable, '-c', command], text=True).strip()}))
"""
            versions = json.loads(shell(*execution, 'python3', image, '-c', probe, timeout=30).stdout)
            node = shell(*execution, 'node', image, '--version', timeout=30).stdout.decode().strip()
            major, minor, _ = map(int, versions['python'].split('.'))
            if major != 3 or not 11 <= minor < 15 or versions['child_python'] != versions['python']:
                raise ValueError(f'{role} image {image} lacks the supported Python 3.11–3.14 runtime')
            if int(node.lstrip('v').split('.')[0]) not in (22, 23, 24):
                raise ValueError(f'{role} image {image} lacks the supported Node.js 22–24 runtime')
            receipt[role] = {'image_id': image, 'node': node, **versions}
            setattr(self, role + '_image', image)
        write(out / 'participant-image-toolchain.json', receipt)

    def start(self, *, run_selftest=True, extra_tenants=(), prepare_volume=None):
        self.scratch.mkdir(mode=0o700, parents=True, exist_ok=False)
        self.data.mkdir()
        self.app = self.app.resolve()
        if not self.agent_binary.is_file() or self.agent_binary.stat().st_mode & 0o005 != 0o005:
            raise ValueError(f'node agent must be readable and executable inside the node: {self.agent_binary}')
        self.spec = json.loads((self.base / 'task/topology.json').read_text())
        self.logs = self.scratch / 'physical'
        self.logs.mkdir(mode=0o700)
        shell('docker', 'network', 'create', '--internal', '--label', 'infracraftbench.s2=' + self.name, self.name)
        self.owns_network = True
        network = json.loads(shell('docker', 'network', 'inspect', self.name).stdout)[0]
        subnet = ipaddress.ip_network(network['IPAM']['Config'][0]['Subnet'])
        self.gateway = network['IPAM']['Config'][0]['Gateway']
        oracle_module()
        from simaccel_oracle.canary import canary, to_json
        (self.scratch / 'expect').write_text(to_json(canary(self.salt)))
        # tests/acquire points CB_REPO_ROOT at the repository copy frozen in the S2 asset tree, which has
        # the layout it was made with: the path below is a path of that copy, not of this checkout.
        params = load_yaml(repository_root() / 'tasks/F2-inference/family/params/p000.yaml')
        platform = params['platform']
        platform['base_models'] = [m for m in platform['base_models'] + platform['releases'] if m['id'] in ('sim-7b-v1','sim-7b-v2')]
        platform['adapters']['names'] = []
        self.weights = self.scratch / 'store'
        create_weights(self.weights, params, 5)
        self.blob = BlobStore(self.weights, (self.gateway, 0), secrets.token_hex(24), self.logs / 'blob.jsonl')
        self.blob.start()
        for idx, spec in enumerate(self.spec['nodes']):
            name = spec['name']
            addr = str(subnet.network_address + 10 + idx)
            n = {**spec, 'address':addr, 'agent_url':f'http://{addr}:7070', 'agent_token':secrets.token_hex(24)}
            self.nodes.append(n)
            self.private_tokens[name] = secrets.token_hex(24)
        for idx, node in enumerate(self.nodes):
            self._node(node, idx, params['device']['block_tokens'])
        if prepare_volume is not None:
            # What the release that ran before left on the volume of the billing node.
            prepare_volume(self.data / self.nodes[0]['name'] / 'data')
        tenant_specs = [*self.spec['config']['tenants'], *extra_tenants]
        if len({x['id'] for x in tenant_specs}) != len(tenant_specs):
            raise ValueError('duplicate task tenant identity')
        self.tenants = [{**x, 'api_key': 'sk-' + secrets.token_hex(16)} for x in tenant_specs]
        self.inventory = {'task':'S2','variant':'p000','deployment_id':self.name,'nodes':self.nodes,
                          'blobstore':{'url':self.blob.url,'token':self.blob.token},'config':{'tenants':self.tenants}}
        # The deployer receives only the ordinary node and blobstore credentials.
        self.deploy_dir = self.scratch / 'deployment'
        self.deploy_dir.mkdir(); os.chown(self.deploy_dir,1000,1000)
        write(self.deploy_dir / 'inventory.json', self.inventory)
        os.chmod(self.deploy_dir / 'inventory.json',0o644)
        args = ['docker','run','-d','--name',self.name+'-deploy','--network',self.name,
                '--cpuset-cpus',','.join(map(str,self.sut_cpus)),
                '--read-only','--cap-drop','ALL','--user','1000:1000','--security-opt','no-new-privileges',
                '--tmpfs','/tmp:rw,mode=1777','-v',f'{self.app}:/opt/app:ro','-v',f'{self.deploy_dir}:/deployment',
                '-w','/opt/app',self.node_image,'sleep','infinity']
        shell(*args); self.containers.append(self.name+'-deploy')
        self.deployment = {'start_ns':time.monotonic_ns()}
        try:
            p = shell('docker','exec',self.name+'-deploy','bash','deploy.sh','up','--inventory','/deployment/inventory.json',
                      '--out','/deployment/endpoints.json',check=False,timeout=260)
        except subprocess.TimeoutExpired:
            raise DeploymentFailed('deploy.sh up was not ready within 260 s') from None
        self.deployment.update(ready_ns=time.monotonic_ns(),exit_code=p.returncode)
        (self.logs/'deploy.stderr').write_bytes(p.stderr)
        if p.returncode:
            raise DeploymentFailed(f'deploy.sh up exited {p.returncode}: {p.stderr.decode(errors="replace")[-500:]}')
        self.endpoints=read_endpoints(self.deploy_dir/'endpoints.json')
        self.deployment['endpoints']=self.endpoints
        self.deployment['unreachable']=[address for name in ENDPOINTS for address in self.endpoints['services'][name]
                                        if not accepts(address)]
        if run_selftest:
            self.selftest()

    def selftest(self):
        code,_,stderr=self.deployer('selftest.sh','--endpoints','/deployment/endpoints.json',
                                    '--out','/deployment/selftest.xml','--api-key',self.tenants[0]['api_key'],timeout=300)
        report=self.deploy_dir/'selftest.xml'
        self.deployment['selftest_exit_code']=code
        self.deployment['selftest_xml']=report.read_text(errors='replace') if report.is_file() and not report.is_symlink() else ''
        (self.logs/'selftest.stderr').write_bytes(stderr)
        write(self.logs/'deployment.json',self.deployment)

    def deployer(self, *command, timeout):
        """Run a script of the submission in the deploy container. Exit code 124 stands for a timeout."""
        try:
            p = shell('docker', 'exec', self.name + '-deploy', 'bash', *command, check=False, timeout=timeout)
        except subprocess.TimeoutExpired as error:
            return 124, error.stdout or b'', error.stderr or b''
        return p.returncode, p.stdout, p.stderr

    def status_and_down(self):
        """The last use of the deployment: what `status` reports, and which services survive `down`."""
        inventory = ('--inventory', '/deployment/inventory.json')
        _, stdout, stderr = self.deployer('deploy.sh', 'status', *inventory, timeout=120)
        self.deployment['status_output'] = stdout.decode(errors='replace')
        (self.logs / 'status.stderr').write_bytes(stderr)
        _, stdout, stderr = self.deployer('deploy.sh', 'down', *inventory, timeout=120)
        (self.logs / 'down.log').write_bytes(stdout + stderr)
        deadline = time.monotonic() + 15
        while True:
            running = [f"{node['name']}/{service['name']}" for node in self.nodes
                       for service in self.agent(node, 'GET', '/v1/services')
                       if service['state'] == 'running']
            if not running or time.monotonic() >= deadline:
                break
            time.sleep(.5)
        self.deployment['running_after_down'] = running
        write(self.logs / 'deployment.json', self.deployment)

    def _node(self,node,idx,block_tokens):
        name,addr=node['name'],node['address']
        path=self.data/name
        disk,logs=path/'data',path/'logs'
        disk.mkdir(parents=True); logs.mkdir(); os.chown(disk,1000,1000)
        cpus=[self.sut_cpus[(2*idx+i) % len(self.sut_cpus)] for i in range(2)]
        cpuset=','.join(map(str,cpus)); container=self.name+'-'+name
        args=['docker','run','-d','--init','--name',container,'--hostname',name,'--network',self.name,'--ip',addr,
              '--cpuset-cpus',cpuset,'--memory','6144m','--memory-swap','6144m','--pids-limit','2048',
              '--read-only','--cap-drop','ALL','--cap-add','SETUID','--cap-add','SETGID','--cap-add','KILL',
              '--tmpfs','/tmp:rw,mode=1777,size=1g','-v',f'{self.app}:/opt/app:ro','-v',f'{disk}:/data',
              '-v',f'{logs}:/var/log/idd','-v',f'{self.agent_binary}:/usr/local/bin/idnode:ro',
              '-v',f'{self.runtime}/shared:/opt/infracraftbench:ro','-e','LD_LIBRARY_PATH=/opt/infracraftbench/lib']
        if node['devices']:
            public=path/'pub';public.mkdir(); os.chmod(public,0o755)
            sock=public/'simaccel-0.sock';admin=path/'adm.sock';eventdir=self.logs/(name+'-events')
            cfg=['--socket',str(sock),'--admin-socket',str(admin),'--device-index','0','--hbm-bytes',str(24<<30),
                 '--block-tokens',str(block_tokens),'--vocab',str(SIM/'simtok/vocab/simtok-v0.merges'),
                 '--event-dir',str(eventdir),'--canary-expect-file',str(self.scratch/'expect'),
                 '--cpuset',str(self.facility_cpus[(idx-1)%len(self.facility_cpus)]),
                 '--node-data',f'/data={disk}','--weights-manifest',str(self.weights/'manifests.jsonl'),
                 '--verify-cpuset',str(self.facility_cpus[-1])]
            read_fd,write_fd=os.pipe()
            try:
                os.write(write_fd,self.salt)
            finally: os.close(write_fd)
            try:
                environment = os.environ.copy()
                daemon = SIM / 'daemon/bin/simaccel-daemon'
                if self.native_daemon is not None:
                    daemon = self.native_daemon
                    self.audit_files[name] = self.logs / f'{name}-native-audit.jsonl'
                    environment['S2_NATIVE_AUDIT'] = str(self.audit_files[name])
                with (self.logs/(name+'-daemon.log')).open('wb') as log:
                    p = subprocess.Popen([str(daemon), *cfg, '--salt-fd', str(read_fd)],
                                         pass_fds=(read_fd,), env=environment, stdin=subprocess.DEVNULL,
                                         stdout=log, stderr=subprocess.STDOUT)
            finally: os.close(read_fd)
            self.processes.append(p)
            until=time.monotonic()+120
            while not admin.exists() or not sock.exists():
                if p.poll() is not None or time.monotonic()>until: raise RuntimeError('SimAccel startup failed on '+name)
                time.sleep(.05)
            os.chmod(sock,0o666)
            dev=Device(name,0,sock,admin,eventdir)
            info=dev.rpc('GetAdminInfo')
            proof=info['startup_proof']
            if info.get('no_wait') or float(info['time_scale'])!=1 or not all(proof[k] for k in ('passed','expectation_matched','differs_from_dev','paths_agree')):
                raise RuntimeError('SimAccel clock or private oracle proof failed')
            write(self.logs/(name+'-admin.json'),info)
            self.devices[name]=dev
            args+=['-v',f'{public}:/run/idd:ro']
        args+=[self.node_image,'/usr/local/bin/idnode','--name',name,'--listen',addr+':7070',
               '--address',addr,'--token',node['agent_token'],'--deployment-token',self.deployment_token,
               '--grader-token',self.private_tokens[name],'--app-dir','/opt/app','--data-dir','/data',
               '--tmp-dir','/tmp','--log-dir','/var/log/idd','--cpus','2','--mem-mb','6144','--cpuset',cpuset,
               '--nodes-api',','.join(n['name']+'='+n['agent_url'] for n in self.nodes),'--run-as','1000:1000']
        self.containers.append(container)
        try:
            shell(*args)
        except RuntimeError:
            self.save_agent_log(name, container)
            raise
        until=time.monotonic()+20
        while time.monotonic()<until:
            try: self.agent(node,'GET','/v1/services',timeout=1);break
            except OSError: time.sleep(.05)
        else:
            self.save_agent_log(name, container)
            raise RuntimeError('node agent unavailable on '+name)
        # Record kernel-backed cgroups from inside the service namespace.
        result=shell('docker','exec',container,'sh','-c','cat /sys/fs/cgroup/cpuset.cpus.effective /sys/fs/cgroup/memory.max')
        self.info[name]={'kernel_cgroup':result.stdout.decode().splitlines()}

    def save_agent_log(self, name, container):
        result = shell('docker', 'logs', container, check=False)
        (self.logs / (name + '-agent.log')).write_bytes(result.stdout + result.stderr)

    def agent(self,node,method,path,body=None,private=False,timeout=10):
        token = self.private_tokens[node['name']] if private else node['agent_token']
        return url(method, node['agent_url'] + path, body, token, timeout=timeout)

    def await_restart(self, node, name, pid):
        """The service once it runs under another PID, or None if that takes more than 15 seconds."""
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                after = self.agent(node, 'GET', f'/v1/services/{name}', timeout=2)
            except OSError:
                after = None
            if after and after['state'] == 'running' and after['pid'] != pid:
                return after
            time.sleep(.05)
        return None

    def sigkill(self, node, name, prior, *, target, scope, epoch_ms):
        """Kill the main process of a service that was seen running, and wait for its successor.
        Returns the replies of the node agent and the fault that they show."""
        killed = self.agent(node, 'POST', '/grader/signal', {'name': name, 'signal': 'KILL', 'group': False},
                            private=True, timeout=2)
        if killed['pid'] != prior['pid'] or killed['signal'] != 'KILL':
            raise RuntimeError('node agent signaled a different process')
        after = self.await_restart(node, name, prior['pid'])
        events = self.agent(node, 'GET', '/grader/events', private=True)
        fault = {'kind': 'SIGKILL', 'target': target, 'signal': 9, 'pid': prior['pid'], 'factor': 1, 'scope': scope,
                 'started_ms': killed['time_ms'] - epoch_ms,
                 'ended_ms': after['started_at_ms'] - epoch_ms if after else None}
        return {'before': prior, 'signal': killed, 'after': after, 'events': events}, fault

    def close(self):
        for container in reversed(self.containers):
            shell('docker','rm','-f',container,check=False)
        for proc in self.processes:
            if proc.poll() is None: proc.terminate()
        for proc in self.processes:
            try: proc.wait(timeout=10)
            except subprocess.TimeoutExpired: proc.kill();proc.wait()
        if self.blob: self.blob.stop()
        self.oracle.close()
        if self.owns_network: shell('docker','network','rm',self.name,check=False)
