import pandas as pd
import os

input_file = "data/preparation/trips.csv"
output_dir = "data/monthly_chunks"
chunksize = 500_000  # adjust if needed

os.makedirs(output_dir, exist_ok=True)

header_written = {}

for chunk in pd.read_csv(input_file, chunksize=chunksize):
    # convert unix timestamp to datetime
    chunk["time_start_dt"] = pd.to_datetime(chunk["time_start"], unit="s", errors="coerce")

    # remove rows where timestamp could not be parsed
    chunk = chunk.dropna(subset=["time_start_dt"])

    # create month key like 2022-08
    chunk["month"] = chunk["time_start_dt"].dt.to_period("M").astype(str)

    # write each month group into its own file
    for month, group in chunk.groupby("month"):
        output_file = os.path.join(output_dir, f"trips_{month}.csv")

        # remove helper columns before saving
        group = group.drop(columns=["time_start_dt", "month"])

        # append if file already exists
        if month not in header_written:
            group.to_csv(output_file, index=False, mode="w", header=True)
            header_written[month] = True
        else:
            group.to_csv(output_file, index=False, mode="a", header=False)

        print(f"Wrote {len(group)} rows to {output_file}")

print("Done.")
