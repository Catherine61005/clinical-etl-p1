
import re, pandas as pd
from dateutil import parser

def standardize_columns(df):
    df.columns=[re.sub(r"[^a-z0-9]+","_",c.strip().lower()).strip("_") for c in df.columns]
    return df

def parse_date(value):
    try:
        return parser.parse(str(value),dayfirst=True).date().isoformat()
    except:
        return None

def normalize_gender(value):
    v=str(value).strip().lower()
    if v in ["m","male"]: return "M"
    if v in ["f","female"]: return "F"
    return "O"

def strip_strings(df):
    return df.apply(lambda c: c.str.strip() if c.dtype=="object" else c)

def remove_exact_duplicates(df):
    return df.drop_duplicates()
