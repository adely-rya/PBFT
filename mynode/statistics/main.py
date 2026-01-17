import glob
import numpy as np
import os

latencies = []
start_times = []
end_times = []
counts = []


for path in glob.glob(f"../logs/*.csv"):


    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue

            # コメント行
            if line.startswith("#"):
                continue

            # メタ情報行: start_ns,end_ns,count
            if "," in line:
                try:
                    start_ns, end_ns, count = map(int, line.split(","))
                    start_times.append(start_ns)
                    end_times.append(end_ns)
                    counts.append(count)
                except ValueError:
                    # 想定外フォーマットは無視
                    pass
                continue

            # latency 行
            try:
                latencies.append(int(line))
            except ValueError:
                pass

latencies = np.array(latencies)

print("==== Latency Statistics ====")
print(f"count        : {len(latencies)}")
print()
print(f"min          : {latencies.min()/1e6:.3f} ms")
print(f"max          : {latencies.max()/1e6:.3f} ms")
print(f"mean         : {latencies.mean()/1e6:.3f} ms")
print(f"variance     : {latencies.var()/1e12:.3f} ms^2")
print(f"stddev       : {latencies.std()/1e6:.3f} ms")
print("---- percentiles ----")
print(f"p50          : {np.percentile(latencies, 50)/1e6:.3f} ms")
print(f"p90          : {np.percentile(latencies, 90)/1e6:.3f} ms")
print(f"p95          : {np.percentile(latencies, 95)/1e6:.3f} ms")
print(f"p99          : {np.percentile(latencies, 99)/1e6:.3f} ms")
print("----------------------")

# === throughput ===
if start_times and end_times:
    total_requests = sum(counts) if counts else len(latencies)
    total_time_ns = max(end_times) - min(start_times)
else:
    total_requests = len(latencies)
    total_time_ns = latencies.sum()

total_time_sec = total_time_ns / 1e9
throughput = total_requests / total_time_sec if total_time_sec > 0 else 0

print()
print("==== Throughput ====")
print(f"total time   : {total_time_sec:.6f} sec")
print(f"requests     : {total_requests}")
print(f"throughput   : {throughput:.2f} req/sec")