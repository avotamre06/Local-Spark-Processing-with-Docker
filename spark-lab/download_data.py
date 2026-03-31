import pandas as pd

# Download dataset
url = "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx"

df = pd.read_excel(url)

# Save as CSV
df.to_csv("data/online_retail.csv", index=False)

print("Dataset downloaded and saved to data/online_retail.csv")