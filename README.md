# cryptoman-socketshark

WebSocket fan-out service for the cryptoman stack (2020). An `aiohttp` server accepts browser connections and streams market events read from Redis to every subscribed client.

- `socketshark.py` / `socketshark2.py`: the server, two iterations.
- `Dockerfile`, `devspace.yaml`, `cryptoman-socketshark-k8s.yaml`: container and Kubernetes deployment.
- `.gitlab-ci.yml`, `.travis.yml`: CI configs of the time.

## Run

```bash
pip install -r requirements.txt
python socketshark.py
```

Redis connection settings come from environment variables.
