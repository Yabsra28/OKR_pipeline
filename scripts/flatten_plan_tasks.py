import json
import pandas as pd

# Load JSON raw data
with open("data/raw/plan_tasks_raw.json", "r", encoding="utf-8") as f:
    data = json.load(f)

flattened_rows = []

for weekly_plan in data:
    weekly_plan_id = weekly_plan.get("id")
    weekly_plan_desc = weekly_plan.get("description")
    for weekly_task in weekly_plan.get("tasks", []):
        weekly_task_id = weekly_task.get("id")
        weekly_task_name = weekly_task.get("task")
        weekly_task_weight = weekly_task.get("weight")
        weekly_task_priority = weekly_task.get("priority")

        for daily_task in weekly_task.get("planTask", []):
            daily_task_id = daily_task.get("id")
            daily_task_name = daily_task.get("task")
            daily_task_weight = daily_task.get("weight")
            daily_task_priority = daily_task.get("priority")
            user = daily_task.get("userId")
            position = daily_task.get("position", "N/A")  # optional

            flattened_rows.append({
                "weekly_plan_id": weekly_plan_id,
                "weekly_plan_desc": weekly_plan_desc,
                "weekly_task_id": weekly_task_id,
                "weekly_task_name": weekly_task_name,
                "weekly_task_weight": weekly_task_weight,
                "weekly_task_priority": weekly_task_priority,
                "daily_task_id": daily_task_id,
                "daily_task_name": daily_task_name,
                "daily_task_weight": daily_task_weight,
                "daily_task_priority": daily_task_priority,
                "user": user,
                "position": position
            })

# Save to processed folder
df = pd.DataFrame(flattened_rows)
df.to_csv("data/processed/flattened_plan_tasks.csv", index=False, encoding="utf-8")
print("✅ Flattening complete!")
