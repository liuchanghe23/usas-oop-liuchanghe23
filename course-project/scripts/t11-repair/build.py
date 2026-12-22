"""Build the original and T11 retry variant from the exact checkout source tree, outside git."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
COMMIT = 'dedc0178918e260823323b8d95005a8cb924b007'
EXPECTED = '38b080e2d608bd2ef5bf9423a6da20bc767e75ae096617109fe2b11f15a161b8'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def insert(path, anchor, line):
    text = path.read_text()
    if text.count(anchor) != 1:
        raise ValueError('Unexpected checkout source: ' + anchor)
    path.write_text(text.replace(anchor, anchor + '\n' + line))


def build(repo, out):
    # Go embeds these paths. Use a disposable Linux build container or private mount namespace.
    app = Path('/usr/src/app')
    if any(app.iterdir()) or os.environ.get('GOPATH') != '/go' or os.environ.get('GOROOT') != '/usr/local/go':
        raise RuntimeError('Use an empty /usr/src/app and the documented build paths')
    archive = subprocess.check_output(['git', '-c', f'safe.directory={repo}', '-C', repo,
                                       'archive', COMMIT + ':src/checkout'])
    subprocess.run(['tar', '-xf', '-', '-C', app], input=archive, check=True)
    os.chdir(app)
    os.environ.update(CGO_ENABLED='0', GOOS='linux', GOARCH='amd64')
    flags = ['go', 'build', '-mod=readonly', '-ldflags', '-s -w', '-o', 'checkout', 'main.go']
    subprocess.run(flags, check=True)
    baseline = sha(app / 'checkout')
    if baseline != EXPECTED:
        raise RuntimeError('Stock executable hash mismatch: ' + baseline)
    config = app / 'kafka/producer.go'
    insert(config, 'for err := range producer.Errors() {', '\t\t\tSaveFailed(err.Msg, logger)')
    insert(app / 'main.go', 'case errMsg := <-cs.KafkaProducerClient.Errors():',
           '\t\t\tkafka.SaveFailed(errMsg.Msg, logger)')
    insert(app / 'main.go', 'svc.KafkaProducerClient, err = kafka.CreateKafkaProducer([]string{svc.kafkaBrokerSvcAddr}, logger)',
           '\t\tgo kafka.RetryFailed([]string{svc.kafkaBrokerSvcAddr}, logger)')
    shutil.copyfile(HERE / 'retry.go', app / 'kafka/retry.go')
    subprocess.run(flags, check=True)
    out.mkdir(exist_ok=True, parents=True)
    shutil.copyfile(app / 'checkout', out / 'checkout')
    (out / 'checkout').chmod(0o755)
    result = dict(source=COMMIT, go=subprocess.check_output(['go', 'version'], text=True).strip(),
                  command=flags, original=baseline, repaired=sha(out / 'checkout'),
                  overlay=sha(HERE / 'retry.go'), builder=sha(HERE / 'build.py'), goSum=sha(app / 'go.sum'))
    (out / 'build.json').write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('repo', type=Path)
    parser.add_argument('out', type=Path)
    args = parser.parse_args()
    build(args.repo.resolve(), args.out.resolve())
