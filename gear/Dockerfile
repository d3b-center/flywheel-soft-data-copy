# Flywheel's soft-copy 0.6.2 exactly as installed on chop, plus one fix.
FROM chop.flywheel.io/soft-copy@sha256:ae0345a616855083c293065c2e42ad509a1a283017c42f680a23a7b462c314f2

# data=json.dumps(x) sends no Content-Type, which chop's nginx answers with a 403; json=x sends application/json.
RUN set -eu; \
    cd /usr/local/lib/python3.12/site-packages; \
    sed -i 's|data=json.dumps({"path": parts})|json={"path": parts}|' flywheel_transfer_utils/FlywheelUtils.py; \
    sed -i 's|data=json.dumps(data)|json=data|' flywheel_transfer_smartcopy/SmartCopier.py; \
    grep -q 'json={"path": parts}' flywheel_transfer_utils/FlywheelUtils.py; \
    grep -q 'copy", json=data' flywheel_transfer_smartcopy/SmartCopier.py; \
    ! grep -rn --include='*.py' 'data=json.dumps' flywheel_transfer_utils flywheel_transfer_smartcopy

COPY manifest.json /flywheel/v0/manifest.json
