"""Build the public Zambia add-on feed independently of WordPress publication."""
import csv
import json
import re
from datetime import date
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup
from dateutil.parser import parse

COLUMNS = "Job Title|Job Type|Job Qualifications|Job Experience|Job Location|Job Field|Date Posted|Deadline|Job Description|Application|Company URL|Company Name|Company Logo|Company Industry|Company Founded|Company Type|Company Website|Company Address|Company Details|Job URL|Estimated Deadline|Salary Range".split("|")
BOARDS = [
    ("https://gozambiajobs.com/jobs", r"^/jobs/\d+-"),
    ("https://www.greatzambiajobs.com/jobs", r"/job-detail/"),
    ("https://jobwebzambia.com/", r"^/jobs/[^/]+/?$"),
]
client = requests.Session()
client.headers["User-Agent"] = "Mimusjobs Zambia vacancy feed (+https://mimusjobs.com)"

def page(url):
    response = client.get(url, timeout=12)
    response.raise_for_status()
    return BeautifulSoup(response.content, "html.parser")

def postings(value):
    if isinstance(value, list):
        for item in value:
            yield from postings(item)
    elif isinstance(value, dict):
        if value.get("@type") == "JobPosting":
            yield value
        yield from postings(value.get("@graph", []))

def info(doc):
    for tag in doc.select('script[type="application/ld+json"]'):
        try:
            yield from postings(json.loads(tag.get_text()))
        except ValueError:
            continue

def clean(html):
    return BeautifulSoup(str(html or ""), "html.parser").get_text(" ", strip=True)

def expired(deadline):
    try:
        return parse(deadline).date() < date.today()
    except (ValueError, TypeError, OverflowError):
        return False

def collect(board, pattern):
    home = page(board)
    links = {}
    for a in home.select("a[href]"):
        url = urljoin(board, a["href"]).split("#")[0].split("?")[0]
        label = a.get_text(" ", strip=True)
        if (urlsplit(url).hostname == urlsplit(board).hostname and re.search(pattern, urlsplit(url).path)
                and len(label) >= 4 and label.lower() not in {"apply","details","apply now","job information"}):
            links.setdefault(url, label)
    for url, label in list(links.items())[:45]:
        try:
            doc = page(url)
        except requests.RequestException as error:
            print("Skipped listing", url, error)
            continue
        data = next(info(doc), {})
        title, _, employer = re.split(r"(?i)( job at | at )", label, maxsplit=1) if re.search(r"(?i)( job at | at )",label) else (label,"","")
        title = clean(data.get("title") or title)
        company = data.get("hiringOrganization") or {}
        location = data.get("jobLocation") or {}
        if isinstance(location,list):
            location = location[0] if location else {}
        address = location.get("address",{}) if isinstance(location,dict) else {}
        address = address if isinstance(address,dict) else {}
        country = address.get("addressCountry","")
        if isinstance(country,dict):
            country = country.get("name","")
        if country and country.lower() not in {"zambia","zm","zmb"}:
            continue
        deadline = str(data.get("validThrough") or "")
        if not deadline:
            match = re.search(r"(?:deadline of this job|closing date|application deadline)\s*:\s*((?:\w+,\s*)?(?:\d{1,2}\s+[A-Za-z]+\s+\d{4}|[A-Za-z]+\s+\d{1,2},?\s+\d{4}))",doc.get_text(" ",strip=True),re.I)
            deadline = match.group(1) if match else ""
        if expired(deadline):
            continue
        desc = clean(data.get("description"))
        yield {"Job Title":title,"Job URL":url,"Application":url,"Company Name":company.get("name",employer) if isinstance(company,dict) else employer,
               "Job Location":", ".join(filter(None,[address.get("addressLocality"),"Zambia"])),
               "Deadline":deadline,"Date Posted":data.get("datePosted",""),"Job Type":data.get("employmentType",""),
               "Job Description":desc[:5000] or f"View the original vacancy for {title} and application instructions."}

def main():
    rows = {}
    for board,pattern in BOARDS:
        count = 0
        try:
            for row in collect(board,pattern):
                key = (row["Job Title"].casefold(),row["Company Name"].casefold()) if row["Company Name"] else row["Job URL"]
                rows.setdefault(key,row)
                count += 1
        except (requests.RequestException, ValueError) as error:
            print(board,error)
        print(board,count,"open listings")
    if not rows:
        raise SystemExit("No local vacancies retrieved; keeping last published feed.")
    with open("posted_jobs.csv","w",encoding="utf-8",newline="") as handle:
        writer = csv.DictWriter(handle,fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows.values())

if __name__ == "__main__":
    main()
