from datetime import date

from aqm.ingest.downloader import file_from_key, parse_listing

PAGE = """<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <IsTruncated>{truncated}</IsTruncated>
  {token}
  <Contents><Key>records/csv.gz/locationid=1/year=2025/month=06/location-1-20250601.csv.gz</Key></Contents>
  <Contents><Key>records/csv.gz/locationid=1/year=2025/month=06/location-1-20250602.csv.gz</Key></Contents>
</ListBucketResult>"""


def test_listing_with_more_pages() -> None:
    xml = PAGE.format(truncated="true", token="<NextContinuationToken>abc</NextContinuationToken>")
    keys, token = parse_listing(xml)
    assert len(keys) == 2
    assert token == "abc"


def test_listing_last_page_has_no_token() -> None:
    _, token = parse_listing(PAGE.format(truncated="false", token=""))
    assert token is None


def test_file_from_key() -> None:
    f = file_from_key("records/csv.gz/locationid=1/year=2025/month=06/location-1-20250601.csv.gz")
    assert f is not None
    assert (f.station_id, f.day) == (1, date(2025, 6, 1))
    assert file_from_key("records/csv.gz/locationid=1/year=2025/") is None
