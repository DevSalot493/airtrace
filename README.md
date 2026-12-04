# AirTrace - air-quality exposure monitor

A local Python backend that backfills public air-quality readings from the OpenAQ archive, stays current through the OpenAQ API, computes the Indian CPCB Air Quality Index and exposure statistics, and sends deduplicated alerts.

Status: work in progress.

## Data and licence

This project uses air-quality data from OpenAQ (openaq.org), originating from CPCB, GPCB and IITM monitoring stations. OpenAQ lists no licence for these stations. The data is used for personal, local analysis only. No data is included in this repository and no copy is served publicly. Please credit OpenAQ and the original data providers. Results are informational and not health advice.
