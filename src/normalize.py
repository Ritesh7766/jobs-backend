"""Conservative job identity, role and geography normalization."""
import re
from html import unescape
from .common import parse_date, public_url, sha

SKILLS = ["Python","SQL","PySpark","Spark","Databricks","Airflow","dbt","Kafka",
          "ETL","AWS","Django","Flask","FastAPI","PostgreSQL","MongoDB","Redis",
          "Docker","Kubernetes","Pandas","NumPy","Delta Lake"]
INDIA = re.compile(r"\b(india|bengaluru|bangalore|hyderabad|mumbai|pune|gurugram|gurgaon|noida|delhi|chennai|kolkata|ahmedabad|kochi|jaipur|indore|chandigarh|trivandrum)\b",re.I)
WORLD = re.compile(r"\b(worldwide|anywhere|globally|global remote)\b",re.I)

def text(value):
    if isinstance(value, list):
        return ", ".join(text(x) for x in value)
    if isinstance(value, dict):
        return str(value.get("name") or value.get("location") or "")
    return str(value or "").strip()

def classify(title):
    t = title.lower()
    if re.search(r"\b(data engineers?|data platform|etl developer|data infrastructure|big data engineer|spark engineer)\b",t):
        return "Data engineering"
    if re.search(r"\b(back.?end|python developer|api engineer|backend|server.side)\b",t):
        return "Backend engineering"
    if "analytics engineer" in t or "analytics developer" in t:
        return "Analytics engineering"
    if re.search(r"\b(data analyst|business intelligence analyst|bi analyst)\b",t):
        return "Data analysis"
    if re.search(r"\b(software engineers?|software developers?|full.?stack|platform engineer|sde)\b",t):
        return "Software engineering"
    return "Other"

def normalize(raw, scope):
    if not isinstance(raw,dict):
        raise ValueError("Non-object posting")
    s = scope["source"]
    description = ""
    published = updated = None
    remote = False
    company = scope.get("company","")
    if s == "greenhouse":
        key,title,location,url = raw.get("id"),raw.get("title"),text(raw.get("location")),raw.get("absolute_url")
        description = text(raw.get("content"))
        updated = parse_date(raw.get("updated_at"))
    elif s == "lever":
        key,title,location,url = raw.get("id"),raw.get("text"),text((raw.get("categories") or {}).get("location")),raw.get("hostedUrl") or raw.get("applyUrl")
        description = text(raw.get("descriptionPlain"))+" "+text(raw.get("description"))
        remote = str(raw.get("workplaceType","")).lower()=="remote"
    elif s == "ashby":
        if raw.get("isListed") is False:
            return None
        key,title,location,url = raw.get("id") or raw.get("jobUrl"),raw.get("title"),text(raw.get("location"))+", "+text(raw.get("secondaryLocations")),raw.get("jobUrl") or raw.get("applyUrl")
        description = text(raw.get("descriptionPlain"))
        # Last published (may be republished), not a guaranteed original listing date.
        published = parse_date(raw.get("publishedAt"))
        remote = str(raw.get("workplaceType","")).lower()=="remote"
    elif s == "himalayas":
        key,title,location,url = raw.get("guid") or raw.get("applicationLink"),raw.get("title"),text(raw.get("locationRestrictions")),raw.get("applicationLink") or raw.get("guid")
        company = text(raw.get("companyName"))
        description = text(raw.get("description"))
        updated = parse_date(raw.get("pubDate"))
        remote = True
        if raw.get("expiryDate") and parse_date(raw["expiryDate"]) and parse_date(raw["expiryDate"]) < scope["fetched_at"]:
            return None
    elif s == "jooble":
        key,title,location,url = raw.get("id") or raw.get("link"),raw.get("title"),text(raw.get("location")),raw.get("link")
        company = text(raw.get("company")) or "Company not specified"
        description = text(raw.get("snippet"))
        # The API provides its last-update timestamp, NOT the original publication date.
        updated = parse_date(raw.get("updated"))
    elif s == "hn_yc":
        key = raw.get("id")
        title = text(raw.get("title"))
        if raw.get("type") != "job" or raw.get("dead") or raw.get("deleted"):
            return None
        # HN job titles normally lead with employer name followed by YC batch.
        m = re.match(r"^(.+?)\s*\(YC\s+[^)]+\)",title,re.I)
        if not m:
            m = re.match(r"^(.+?)\s+(?:is hiring|is looking for)\b",title,re.I)
        company = m.group(1).strip() if m else "YC startup (see post)"
        url = raw.get("url") or (f"https://news.ycombinator.com/item?id={key}" if key else None)
        description = unescape(re.sub(r"<[^>]+>"," ",text(raw.get("text"))))
        published = parse_date(raw.get("time"))
        # Only use explicit geography in the title or a dedicated location field.
        mloc = re.search(r"\blocation\s*:\s*([^;\n]{1,100})",description,re.I)
        location = mloc.group(1).strip() if mloc else ""
        if not location:
            # Title-only matches are conservative: India, worldwide, or remote hints.
            if INDIA.search(title):
                location = "India" + (" / Remote" if re.search(r"\bremote\b",title,re.I) else "")
            elif WORLD.search(title):
                location = "Remote / Worldwide"
            elif re.search(r"\bremote\b",title,re.I):
                location = "Remote (eligibility unverified)"
        remote = "remote" in location.lower()
    else:
        raise ValueError("Source not supported")
    url = public_url(url)
    title,company,location = text(title),text(company),text(location).strip(" ,") or "Not specified"
    if not key or not title or not company or not url:
        raise ValueError("Missing posting identity, title, company or URL")
    role = classify(title)
    is_remote = remote or "remote" in location.lower()
    if INDIA.search(location):
        eligibility = "Remote India" if is_remote else "India"
    elif is_remote and WORLD.search(location):
        eligibility = "Remote India"
    elif is_remote or location == "Not specified" or re.search(r"relocation (assistance|support)|visa sponsorship", description, re.I):
        eligibility = "Review"
    else:
        eligibility = "Outside India"
    skills = [x for x in SKILLS if re.search(r"(?<!\w)"+re.escape(x)+r"(?!\w)",title+" "+description,re.I)]
    score = min(100, (35 if role in ("Data engineering","Backend engineering") else 15 if role!="Other" else 0)+5*len(skills)+(15 if eligibility!="Review" else 0))
    return {"listing_id":sha(scope["scope"],str(key)),"job_id":sha(url),"scope":scope["scope"],
            "source":s,"title":title[:500],"company":company[:250],"location":location[:500],
            "url":url,"role":role,"eligibility":eligibility,"published_at":published,
            "updated_at":updated,"skills":skills,"score":score,"seen_at":scope["fetched_at"]}
