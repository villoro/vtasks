from prefect import flow
from prefect import task

from vtasks.jobs.backups.tasks import COPY_TASKS

FLOW_NAME = "backups.copy"


def clean_name(location):
    return location.replace("/", "_").replace(":", "_")


@flow(name=FLOW_NAME)
def copy():
    for copy_task in COPY_TASKS:
        name = f"{FLOW_NAME}.{clean_name(copy_task.origin)}-{clean_name(copy_task.destination)}"
        task(name=name)(copy_task.copy)()


if __name__ == "__main__":
    copy()
