
from transform import normalize_gender,parse_date
def test_gender(): assert normalize_gender('MALE')=='M'
def test_gender2(): assert normalize_gender('Female')=='F'
def test_date1(): assert parse_date('15-01-2024')=='2024-01-15'
def test_date2(): assert parse_date('15/01/2024')=='2024-01-15'
def test_date3(): assert parse_date('2024-01-15')=='2024-01-15'
