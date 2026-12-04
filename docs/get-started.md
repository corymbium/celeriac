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
pip install 'celeriac[nats]'
```

For a local demo, you can start a NATS server using the official Docker image:

```bash
docker run -d --name demo-nats -p 4222:4222 nats:latest
```

Configure the connection using environment variables:

```bash
CELERIAC_NATS__URL=nats://localhost:4222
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
pip install 'celeriac[webhooks]'
```

By default, Celeriac looks for webhook definitions in `celeriac/webhooks/`.

Create `celeriac/webhooks/notifications.yaml`:

```yaml
name: task-notifications

events:
  - task-succeeded
  - task-failed

vars:
  endpoint: https://example.com/webhooks/celery

request:
  method: POST
  url: "{{ vars.endpoint }}"
  headers:
    Authorization: "Bearer {{ env.WEBHOOK_TOKEN }}"
  payload:
    event: "{{ event.type }}"
    task: "{{ event.task_name }}"
    task_id: "{{ event.task_id }}"
```

Set your environment variables in `.env`:

```dotenv
WEBHOOK_TOKEN=your-secret-token
```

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
