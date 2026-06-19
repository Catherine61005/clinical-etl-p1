
def validate_range(value,min_v,max_v):
    try:
        v=float(value)
        return min_v<=v<=max_v
    except:
        return False

def bp_classification(sys,dia):
    try:
        sys=float(sys); dia=float(dia)
    except:
        return None
    if sys>180 or dia>120: return "Hypertensive Crisis"
    if sys>=140 or dia>=90: return "Hypertension Stage 2"
    if sys>=130 or dia>=80: return "Hypertension Stage 1"
    if sys>=120 and dia<80: return "Elevated"
    return "Normal"
