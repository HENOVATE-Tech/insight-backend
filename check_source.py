import workflows.ingestion_tasks
import inspect
from workflows.ingestion_tasks import process_dataset_task

print(f"Source of task.run:\n{inspect.getsource(process_dataset_task.run)}")
