import asyncio
from workflows.ingestion_tasks import process_dataset_task

def run_manual():
    tenant_id = "SMARTAIRS"
    dataset_id = "DS-1767927997"
    
    print(f"Manually triggering task.run() for {dataset_id}...")
    try:
        # Now it only takes 2 arguments
        process_dataset_task.run(tenant_id, dataset_id)
        print("Task finished successfully!")
    except Exception as e:
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    run_manual()
