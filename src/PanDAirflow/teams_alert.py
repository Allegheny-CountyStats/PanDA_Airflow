import base64
import json
import logging
import os

import requests
from airflow.sdk import Variable
from airflow.sdk.bases.notifier import BaseNotifier
from .hitl_links import review_link

log = logging.getLogger(__name__)

# County TLS inspection re-signs outbound HTTPS with the Allegheny CA, which is in the OS bundle but not in certifi
SYSTEM_CA_BUNDLE = '/etc/ssl/certs/ca-certificates.crt'
# Teams rejects webhook messages over about 28 KB, so embedded images must stay small
MAX_MESSAGE_BYTES = 28 * 1024
IMAGE_TYPES = {'.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.gif': 'image/gif'}
# status -> (heading, Adaptive Card text color)
TASK_STATUS = {
    'failed': ('Task Failed', 'Attention'),
    'succeeded': ('Task Succeeded', 'Good'),
    'retry': ('Task Up for Retry', 'Warning'),
}


class TeamsPostError(Exception):
    """A Teams post failed. The message holds only the error type, HTTP status and cause, never the webhook URL."""


def ca_bundle():
    if os.environ.get('REQUESTS_CA_BUNDLE'):
        return os.environ['REQUESTS_CA_BUNDLE']
    return SYSTEM_CA_BUNDLE if os.path.exists(SYSTEM_CA_BUNDLE) else True


def safe_reason(exc):
    """Innermost cause (e.g. 'certificate verify failed: ...') without the request URL, which holds the webhook signature."""
    while getattr(exc, 'reason', None) is not None or (exc.args and isinstance(exc.args[0], Exception)):
        exc = exc.reason if getattr(exc, 'reason', None) is not None else exc.args[0]
    msg = str(getattr(exc, 'verify_message', '') or getattr(exc, 'strerror', '') or '')
    return f'{type(exc).__name__}: {msg}' if msg and 'http' not in msg.lower() else type(exc).__name__


def safe_error(e):
    """'HTTPError, HTTP 400; cause: ...' for logs and TeamsPostError; never includes str(e)."""
    if isinstance(e, TeamsPostError):
        return str(e)
    status = getattr(getattr(e, 'response', None), 'status_code', None)
    return f"{type(e).__name__}{f', HTTP {status}' if status else ''}; cause: {safe_reason(e)}"


def _prod():
    # Same rule as short_circuits.dev_test
    return Variable.get('DEV_POWER_SWITCH', default='FALSE') == 'TRUE'


def _card_message(body, actions=None):
    content = {
        '$schema': 'http://adaptivecards.io/schemas/adaptive-card.json',
        'type': 'AdaptiveCard',
        'version': '1.4',
        'body': body,
    }
    if actions:
        content['actions'] = actions
    return {
        'type': 'message',
        'attachments': [{'contentType': 'application/vnd.microsoft.card.adaptive', 'content': content}],
    }


def _post_card(variable_name, message):
    size = len(json.dumps(message).encode('utf-8'))
    if size > MAX_MESSAGE_BYTES:
        raise ValueError(f'Teams message is {size} bytes, over the {MAX_MESSAGE_BYTES}-byte limit; '
                         'use smaller images or link to the files instead.')
    try:
        resp = requests.post(Variable.get(variable_name), json=message, timeout=30, verify=ca_bundle())
        resp.raise_for_status()
    except Exception as e:
        # from None: requests errors include the webhook URL, which is a secret, and must not reach task logs
        raise TeamsPostError(safe_error(e)) from None


def _image_element(image):
    """A file path or (file name, bytes) -> Adaptive Card Image with a base64 data URI."""
    if isinstance(image, (tuple, list)):
        name, data = image
    else:
        name = image
        with open(image, 'rb') as f:
            data = f.read()
    mime = IMAGE_TYPES.get(os.path.splitext(str(name))[1].lower())
    if not mime:
        raise ValueError(f'Unsupported image type for {os.path.basename(str(name))}; use one of {sorted(IMAGE_TYPES)}.')
    return {'type': 'Image', 'url': f"data:{mime};base64,{base64.b64encode(data).decode('ascii')}",
            'altText': os.path.basename(str(name))}


def build_message(title, text='', images=None, links=None, facts=None):
    """Adaptive Card message: title, optional facts (dict), Markdown text, images and link buttons ((label, url) pairs)."""
    body = [{'type': 'TextBlock', 'text': title, 'weight': 'Bolder', 'size': 'Medium', 'wrap': True}]
    if facts:
        body.append({'type': 'FactSet', 'facts': [{'title': str(k), 'value': str(v)} for k, v in facts.items()]})
    if text:
        body.append({'type': 'TextBlock', 'text': text, 'wrap': True})
    body.extend(_image_element(i) for i in images or [])
    actions = [{'type': 'Action.OpenUrl', 'title': label, 'url': url} for label, url in links or []]
    return _card_message(body, actions)


def send_teams_message(variable_name, title, text='', images=None, links=None, facts=None, prod_only=True):
    """
    Posts a DAG-defined message to the Teams chat or channel whose Workflows webhook URL is in Airflow Variable
    `variable_name`. Webhooks can't carry files: embed small images, and link to other files (e.g. on SharePoint).

    :param images: file paths or (file name, bytes) pairs; .png, .jpg/.jpeg or .gif.
    :param links: (label, url) pairs, shown as buttons.
    :param facts: dict shown as a two-column fact list.
    :param prod_only: skip unless DEV_POWER_SWITCH is TRUE; set False to test from dev.
    :return: True if posted, False if skipped on dev.
    :raises ValueError: message too large or unsupported image type.
    :raises TeamsPostError: the post failed.
    """
    if prod_only and not _prod():
        log.info('DEV_POWER_SWITCH is not TRUE; skipping Teams message.')
        return False
    _post_card(variable_name, build_message(title, text, images, links, facts))
    return True


class TeamsMessageNotifier(BaseNotifier):
    """
    Notifier form of send_teams_message, for on_*_callback or notifiers=[...]. A failed post is logged
    as a warning and does not fail the task.
    """

    template_fields = ('title', 'text', 'images', 'links', 'facts')

    def __init__(self, variable_name, title, text='', images=None, links=None, facts=None, prod_only=True):
        super().__init__()
        self.variable_name = variable_name
        self.title = title
        self.text = text
        self.images = images
        self.links = links
        self.facts = facts
        self.prod_only = prod_only

    def notify(self, context):
        try:
            send_teams_message(self.variable_name, self.title, self.text, self.images, self.links, self.facts,
                               self.prod_only)
        except Exception as e:
            log.warning('Teams message failed (%s).', safe_error(e))


class TeamsTaskNotifier(BaseNotifier):
    """
    Teams counterpart of slack_alert.task_fail_slack_alert: posts the task, DAG, run, timings and a log
    button. Use as on_failure_callback, or with status='succeeded'/'retry' on the matching callback.

    :param variable_name: Airflow Variable holding the Teams Workflows webhook URL.
    :param status: 'failed' (default), 'succeeded' or 'retry'; sets the heading and its color.
    :param title: optional heading in place of the status heading (templated).
    :param prod_only: skip unless DEV_POWER_SWITCH is TRUE; set False to post from dev too.
    """

    template_fields = ('title',)

    def __init__(self, variable_name, status='failed', title=None, prod_only=True):
        super().__init__()
        if status not in TASK_STATUS:
            raise ValueError(f'status must be one of {sorted(TASK_STATUS)}')
        self.variable_name = variable_name
        self.status = status
        self.title = title
        self.prod_only = prod_only

    def build_card(self, context):
        ti = context['task_instance']
        heading, color = TASK_STATUS[self.status]
        facts = [
            {'title': 'Task', 'value': ti.task_id},
            {'title': 'DAG', 'value': ti.dag_id},
            {'title': 'Run', 'value': ti.run_id},
            {'title': 'Execution Time', 'value': str(context.get('data_interval_start'))},
        ]
        start, end = getattr(ti, 'start_date', None), getattr(ti, 'end_date', None)
        if start:
            facts.append({'title': 'Start', 'value': start.strftime('%Y-%m-%d %H:%M:%S %Z')})
        if end:
            facts.append({'title': 'End', 'value': end.strftime('%Y-%m-%d %H:%M:%S %Z')})
        duration = getattr(ti, 'duration', None) or ((end - start).total_seconds() if start and end else None)
        if duration is not None:
            facts.append({'title': 'Duration', 'value': f'{duration:.0f} s'})
        if getattr(ti, 'try_number', None) is not None:
            facts.append({'title': 'Try', 'value': str(ti.try_number)})
        exc = context.get('exception')
        if exc is not None:
            # Type only: exception text can hold data values or connection details
            facts.append({'title': 'Error', 'value': type(exc).__name__})
        body = [
            {'type': 'TextBlock', 'text': self.title or heading, 'weight': 'Bolder', 'size': 'Medium',
             'color': color, 'wrap': True},
            {'type': 'FactSet', 'facts': facts},
        ]
        log_url = getattr(ti, 'log_url', None)
        actions = [{'type': 'Action.OpenUrl', 'title': 'View log', 'url': log_url}] if log_url else None
        return _card_message(body, actions)

    def notify(self, context):
        if self.prod_only and not _prod():
            log.info('DEV_POWER_SWITCH is not TRUE; skipping Teams notification.')
            return
        # A failed post must not fail the callback or hide the task's own error
        try:
            _post_card(self.variable_name, self.build_card(context))
        except Exception as e:
            log.warning('Teams notification failed (%s).', safe_error(e))


def task_fail_teams_alert(variable_name, prod_only=True):
    """on_failure_callback posting to the Teams target in `variable_name`, like task_fail_slack_alert for Slack."""
    return TeamsTaskNotifier(variable_name, prod_only=prod_only)


class TeamsHITLNotifier(BaseNotifier):
    """
    Posts a Teams channel message (Adaptive Card) when a HITL operator starts waiting,
    with a button linking to the Airflow Required Actions page. Responses still happen in Airflow.

    :param variable_name: Airflow Variable holding the Teams Workflows webhook URL
        (include "secret" in the name so Airflow masks it).
    :param title: card heading.
    :param prod_only: skip unless DEV_POWER_SWITCH is TRUE; set False to post from dev too.
    """

    def __init__(self, variable_name, title='Airflow approval needed', prod_only=True):
        super().__init__()
        self.variable_name = variable_name
        self.title = title
        self.prod_only = prod_only

    def build_card(self, context, link):
        ti = context['task_instance']
        task = context['task']
        facts = [
            {'title': 'DAG', 'value': ti.dag_id},
            {'title': 'Run', 'value': str(context.get('data_interval_end') or ti.run_id)},
        ]
        if task.execution_timeout and ti.start_date:
            respond_by = ti.start_date + task.execution_timeout
            facts.append({'title': 'Respond by', 'value': respond_by.strftime('%Y-%m-%d %H:%M %Z')})
        return _card_message(
            [
                {'type': 'TextBlock', 'text': self.title, 'weight': 'Bolder', 'size': 'Medium', 'wrap': True},
                {'type': 'FactSet', 'facts': facts},
                {'type': 'TextBlock', 'text': getattr(task, 'body', None) or '', 'wrap': True},
            ],
            [{'type': 'Action.OpenUrl', 'title': 'Review in Airflow', 'url': link}],
        )

    def notify(self, context):
        if self.prod_only and not _prod():
            log.info('DEV_POWER_SWITCH is not TRUE; skipping Teams notification.')
            return
        # A failed post must not fail the HITL task; the request is still answerable in the UI
        try:
            _post_card(self.variable_name, self.build_card(context, review_link(context)))
        except Exception as e:
            # Never log str(e): requests errors include the webhook URL, which is a secret
            log.warning('Teams notification failed (%s).', safe_error(e))
