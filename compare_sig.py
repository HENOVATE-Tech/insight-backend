import inspect
from workflows.ingestion_tasks import process_upload_task, process_dataset_task

print(f"process_upload_task sig: {inspect.signature(process_upload_task.run)}")
print(f"process_dataset_task sig: {inspect.signature(process_dataset_task.run)}")
