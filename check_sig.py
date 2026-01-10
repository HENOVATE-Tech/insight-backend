import inspect
from workflows.ingestion_tasks import process_dataset_task

task_func = process_dataset_task.run
sig = inspect.signature(task_func)
print(f"Task .run() Signature: {sig}")
print(f"Task .run() Args: {len(sig.parameters)}")
for name, param in sig.parameters.items():
    print(f"  {name}: {param.kind}")

# Also check the task object itself
print(f"Task object: {process_dataset_task}")
