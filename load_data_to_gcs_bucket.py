import gcsfs
import pandas as pd

file_path = './dataset/global_health_data.csv'
df = pd.read_csv(file_path)
df.to_csv('gs://bucket-global-health/global_health_data.csv', index=False)