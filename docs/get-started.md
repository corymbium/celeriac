# Get Started

Celeriac connects to your Celery application, listens for task events, and makes them available to external systems through NATS or HTTP webhooks.

Let's get it running.

## 1. Install Celeriac

Install the core package:

```bash
pip install --pre corymbium-celeriac
```

Celeriac works without any additional integration dependencies. You can add optional integrations whenever you need them.

## 2. Connect your Celery application

Already have a Celery application? Great! Skip this step and use its import path in the next section.

Otherwise, let's create a tiny example.

First, install Celery with Redis support:

```bash
pip install 'celery[redis]'
```

Create `demo.py`:

```python
from celery import Celery

app = Celery(
    "demo",
    broker="redis://localhost:6379/0",
)


@app.task(name="hello")
def hello():
    print("Hello from Celery!")
    return "Hello!"
```

Start Redis as a container and make it available on localhost:6379:

```bash
docker run -d --name demo-redis -p 6379:6379 redis:alpine
```

Your Celery application is now ready. Make sure Redis is running before continuing.

## 3. Start the agent

Start your Celery worker with event reporting enabled:

```bash
celery -A demo:app worker --loglevel=INFO --events
```

In another terminal, start Celeriac:

```bash
celeriac --app demo:app agent
```

That's it! Celeriac is now listening for events from your Celery application.

By default, events are logged to the console.

## 4. Trigger your first task

Let's send a task using the Celery CLI:

```bash
celery -A demo:app call hello
```

Watch the Celeriac terminal. You should see events as the task is received, started, and completed.

**Your first event bridge is running!**

## 5. Connect external systems

Celeriac supports optional integrations. Install only what you need.

### NATS

Install Celeriac with NATS support:

```bash
pip install --pre 'corymbium-celeriac[nats]'
```

For a local demo, you can start a NATS server using the official Docker image:

```bash
docker run -d --name demo-nats -p 4222:4222 nats:latest
```

Configure the connection using environment variables:

```bash
export CELERIAC_NATS__URL=nats://localhost:4222
```

Start the agent as before:

```bash
celeriac --app demo:app agent
```

Celeriac will automatically publish events to NATS.

Events are published using subjects such as:

```text
celeriac.events.task.started
celeriac.events.task.succeeded
```

NATS authentication is also supported through credentials files, tokens, or username/password.

See [NATS Integration](guides/nats.md) for authentication and configuration details.


### HTTP webhooks

Install webhook support:

```bash
pip install --pre 'corymbium-celeriac[webhooks]'
```

Create a directory for webhook templates and set `CELERIAC_WEBHOOKS_DIR` to its path:

```bash
mkdir -p webhooks
export CELERIAC_WEBHOOKS_DIR="${PWD}/webhooks"
```

### Configure webhook templates

Create a webhook template at `webhooks/notifications.yaml`:

```yaml
name: task-notifications

events:
  - task-started
  - task-succeeded
  - task-failed

vars:
  endpoint: {{ env.WEBHOOK_URL }}
  token: {{ env.WEBHOOK_TOKEN }}

request:
  method: POST
  url: "{{ vars.endpoint }}"
  headers:
    Authorization: "Bearer {{ vars.token }}"
  payload:
    event: "{{ event.type }}"
    task: "{{ event.task_name }}"
    task_id: "{{ event.task_id }}"
```

Configure the environment variables used by your templates:

```bash
export CELERIAC_WEBHOOKS_ENV__WEBHOOK_URL="https://example.com/webhooks"
export CELERIAC_WEBHOOKS_ENV__WEBHOOK_TOKEN="your-secret-token"
```

!!! note "Template environment variables"

    Only environment variables prefixed with `CELERIAC_WEBHOOKS_ENV__` are exposed to webhook templates through the `env` namespace.

    This prefix-based approach provides a simple allowlist: templates can access explicitly exposed variables without having access to the entire process environment.

    For example, `CELERIAC_WEBHOOKS_ENV__WEBHOOK_URL` is available in templates as `env.WEBHOOK_URL`.

Restart the agent. Celeriac will automatically discover the definition and register the webhook.

Templates can access three contexts:

- `event` — the normalized Celery event.
- `env` — environment variables.
- `vars` — variables defined in the webhook configuration.

See [Webhooks](guides/webhooks.md) for more examples and configuration options.

---

## What's next?

You've got Celeriac running. Now explore what else it can do:

- [NATS Integration](guides/nats.md)
- [Webhooks](guides/webhooks.md)
- [Configuration](guides/configuration.md)
- [CLI Reference](reference/cli.md)
