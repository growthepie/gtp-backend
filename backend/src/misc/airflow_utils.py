import os
from src.misc.helper_functions import send_discord_message
from airflow.models import Variable

USER_IDS = {
    'mseidl': '693484083895992393',
    'lorenz': '790276642660548619',
    'nader': '326358477335298050',
    'martin': '1139314584671490089',
    'tobi': '898167530202464278',
}

def alert_via_webhook(context, user=None):
    dag_run = context.get('dag_run')
    task_instance = context.get('task_instance')
    exception = context.get('exception')
    webhook_url = Variable.get("DISCORD_ALERTS")

    dag = context.get('dag')
    owner = user or (dag.default_args.get('owner', 'mseidl') if dag and dag.default_args else 'mseidl')
    user_id = USER_IDS.get(owner, USER_IDS['mseidl'])

    message = f"<@{user_id}> -- A failure occurred in {dag_run.dag_id} on task {task_instance.task_id}. Might just be a transient issue -- Exception: {exception}"
    send_discord_message(message[:499], webhook_url)

