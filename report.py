
from datetime import datetime
def generate_metrics(total,clean,flagged):
    score=round((clean/max(total,1))*100,2)
    return {"total_rows":total,"clean_rows":clean,"flagged_rows":flagged,"quality_score":score}

def report_filename():
    return f"quality_report_{datetime.now().strftime('%Y%m%d')}.csv"
