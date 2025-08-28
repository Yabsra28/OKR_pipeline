import pandas as pd

# Load static cleaned data
static_df = pd.read_csv("data/final/Planning_final.csv")

# Load live processed data
live_df = pd.read_csv("data/processed/flattened_plan_tasks.csv")

# Keep only required columns
live_df = live_df[["daily_task_name", "weekly_task_name", "weekly_task_id", "user", "position"]]
static_df = static_df[["daily plan", "weekly plan", "keyresult", "objective", "user", "position"]]

# Rename live columns to match static
live_df = live_df.rename(columns={
    "daily_task_name": "daily plan",
    "weekly_task_name": "weekly plan",
    "weekly_task_id": "keyresult"
})

# Concatenate
final_df = pd.concat([static_df, live_df], ignore_index=True)

# Save final integrated file
final_df.to_csv("data/final/Planning_integrated.csv", index=False)
print("✅ Static and live data merged successfully!")
