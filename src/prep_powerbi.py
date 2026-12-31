import ast
import pandas as pd

# غيّري المسار إذا كان ملف movies_metadata.csv في مكان ثاني
df = pd.read_csv("movies_metadata.csv", low_memory=False)


def get_primary_genre(val):
  try:
    genres = ast.literal_eval(val)
    if isinstance(genres, list) and len(genres) > 0:
      return genres[0].get("name", "Unknown")
  except Exception:
    pass
  return "Unknown"


df["Primary_Genre"] = df["genres"].apply(get_primary_genre)

for col in ["budget", "revenue", "vote_average", "vote_count"]:
  df[col] = pd.to_numeric(df[col], errors="coerce")

clean_df = df[
    ["title", "Primary_Genre", "budget", "revenue", "vote_average", "vote_count"]
].dropna(subset=["title", "budget", "revenue", "vote_average", "vote_count"])

# أخذ أول 3000 صف نظيف لتحقيق شرط الحد الأدنى (1000 صف) بسرعة وسلاسة
sample_df = clean_df.head(3000)
sample_df.to_csv("powerbi_movies_3000.csv", index=False, encoding="utf-8-sig")

print("تم الحفظ بنجاح! عدد الصفوف:", len(sample_df))
