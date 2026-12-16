# shellcheck shell=bash
# Run by the Slurm container (/etc/dev-cluster/init.d) before it reports
# ready: the checkout's freva-client, editable, into jobgate's virtualenv,
# so jobs run the code you are editing. Once per container: its
# dependencies come from the uv cache volume after the first time.
if [ ! -x /opt/jobgate/bin/freva-client ]; then
    echo "freva-client: installing /freva/freva-client into /opt/jobgate"
    env -u UV_NO_CACHE uv pip install --quiet --python /opt/jobgate/bin/python \
        -e /freva/freva-client
fi
